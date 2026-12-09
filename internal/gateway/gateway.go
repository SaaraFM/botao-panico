package gateway

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"

	"github.com/plataforma-mulher/botao-panico/internal/discovery"
	"github.com/plataforma-mulher/botao-panico/internal/observabilidade"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Rota associa um prefixo de caminho HTTP a um serviço registrado no Discovery.
type Rota struct {
	PrefixoCaminho string
	Servico        string
}

// Gateway atua como ponto de entrada único (borda), descobrindo e balanceando instâncias.
type Gateway struct {
	Rotas       []Rota
	Discovery   *discovery.Cliente
	Balanceador Balanceador
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
		w.ResponseWriter.WriteHeader(status)
	}
}

func (w *statusWriter) Write(body []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(body)
}

// Novo cria um API Gateway configurado com suas rotas, cliente de discovery e balanceador.
func Novo(rotas []Rota, disc *discovery.Cliente, bal Balanceador) *Gateway {
	return &Gateway{
		Rotas:       rotas,
		Discovery:   disc,
		Balanceador: bal,
	}
}

func (g *Gateway) combinarRota(caminho string) (Rota, bool) {
	var melhor Rota
	encontrada := false
	for _, r := range g.Rotas {
		if strings.HasPrefix(caminho, r.PrefixoCaminho) {
			if !encontrada || len(r.PrefixoCaminho) > len(melhor.PrefixoCaminho) {
				melhor = r
				encontrada = true
			}
		}
	}
	return melhor, encontrada
}

// ServeHTTP resolve a rota pelo prefixo mais longo, consulta o Discovery,
// escolhe uma instância via Balanceador e encaminha via ReverseProxy.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rota, ok := g.combinarRota(r.URL.Path)
	if !ok {
		w.Header().Set("Content-Type", "application/json")
		http.Error(w, `{"erro":"nenhuma rota configurada para este caminho"}`, http.StatusNotFound)
		return
	}

	instancias, err := g.Discovery.Buscar(r.Context(), rota.Servico)
	if err != nil {
		slog.Error("gateway: falha ao consultar discovery", "servico", rota.Servico, "erro", err)
		w.Header().Set("Content-Type", "application/json")
		http.Error(w, `{"erro":"discovery indisponível"}`, http.StatusBadGateway)
		return
	}
	if len(instancias) == 0 {
		w.Header().Set("Content-Type", "application/json")
		http.Error(w, `{"erro":"nenhuma instância saudável disponível"}`, http.StatusServiceUnavailable)
		return
	}

	alvo, err := g.Balanceador.Escolher(rota.Servico, instancias)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		http.Error(w, `{"erro":"não foi possível selecionar instância"}`, http.StatusServiceUnavailable)
		return
	}
	if lib, ok := g.Balanceador.(Liberador); ok {
		defer lib.Liberar(rota.Servico, alvo)
	}

	alvoURL, err := url.Parse(alvo)
	if err != nil {
		slog.Error("gateway: endereço de instância inválido", "alvo", alvo, "erro", err)
		w.Header().Set("Content-Type", "application/json")
		http.Error(w, `{"erro":"endereço de instância inválido"}`, http.StatusBadGateway)
		return
	}

	corrID := observabilidade.ExtrairOuGerarCorrelationID(r.Header.Get("X-Correlation-ID"))
	routePath := observabilidade.NormalizarRota(r.URL.Path)
	ctxExtraido := otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header))
	ctxReq, span := otel.Tracer("botao-panico/gateway").Start(ctxExtraido, "gateway.proxy",
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(
			attribute.String("http.request.method", r.Method),
			attribute.String("http.route", routePath),
			attribute.String("service.name", rota.Servico),
		),
	)
	defer span.End()
	ctxReq, spanCliente := otel.Tracer("botao-panico/gateway").Start(ctxReq, "HTTP proxy",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("server.address", alvoURL.Host)),
	)
	defer spanCliente.End()

	attrs := []any{
		"correlation_id", corrID,
		"metodo", r.Method,
		"rota", routePath,
		"servico", rota.Servico,
		"instancia", alvo,
	}
	if spanCliente.SpanContext().IsValid() {
		attrs = append(attrs, "trace_id", spanCliente.SpanContext().TraceID().String())
	}
	slog.Info("gateway: encaminhando requisição", attrs...)

	ctxReq, cancelar := context.WithTimeout(ctxReq, 10*time.Second)
	defer cancelar()

	reqSaida := r.Clone(ctxReq)
	reqSaida.Header.Set("X-Correlation-ID", corrID)
	reqSaida.Header.Set("X-Request-ID", corrID)
	otel.GetTextMapPropagator().Inject(ctxReq, propagation.HeaderCarrier(reqSaida.Header))
	if reqSaida.Header.Get("traceparent") == "" {
		reqSaida.Header.Set("traceparent", observabilidade.ObterTraceparent(ctxReq))
	}

	proxy := httputil.NewSingleHostReverseProxy(alvoURL)
	proxy.Transport = &http.Transport{
		DialContext: (&net.Dialer{
			Timeout: 3 * time.Second,
		}).DialContext,
		ResponseHeaderTimeout: 10 * time.Second,
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		slog.Error("gateway: erro no proxy reverso", "correlation_id", corrID, "alvo", alvo, "erro_tipo", fmt.Sprintf("%T", err))
		w.Header().Set("Content-Type", "application/json")
		http.Error(w, `{"erro":"instância de destino indisponível"}`, http.StatusBadGateway)
	}
	rec := &statusWriter{ResponseWriter: w}
	proxy.ServeHTTP(rec, reqSaida)
	if rec.status == 0 {
		rec.status = http.StatusOK
	}
	spanCliente.SetAttributes(attribute.Int("http.response.status_code", rec.status))
	span.SetAttributes(attribute.Int("http.response.status_code", rec.status))
	if rec.status >= http.StatusBadRequest {
		spanCliente.SetStatus(codes.Error, http.StatusText(rec.status))
		span.SetStatus(codes.Error, http.StatusText(rec.status))
	}
}
