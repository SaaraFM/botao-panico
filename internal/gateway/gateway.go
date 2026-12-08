package gateway

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"

	"github.com/plataforma-mulher/botao-panico/internal/discovery"
	"github.com/plataforma-mulher/botao-panico/internal/observabilidade"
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
	tp := observabilidade.ExtrairOuGerarTraceparent(r.Header.Get("traceparent"))

	slog.Info("gateway: encaminhando requisição",
		"correlation_id", corrID,
		"traceparent", tp,
		"metodo", r.Method,
		"caminho", r.URL.Path,
		"servico", rota.Servico,
		"instancia", alvo,
	)

	ctxReq, cancelar := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancelar()

	reqSaida := r.Clone(ctxReq)
	reqSaida.Header.Set("X-Correlation-ID", corrID)
	reqSaida.Header.Set("X-Request-ID", corrID)
	reqSaida.Header.Set("traceparent", tp)

	proxy := httputil.NewSingleHostReverseProxy(alvoURL)
	proxy.Transport = &http.Transport{
		DialContext: (&net.Dialer{
			Timeout: 3 * time.Second,
		}).DialContext,
		ResponseHeaderTimeout: 10 * time.Second,
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		slog.Error("gateway: erro no proxy reverso", "correlation_id", corrID, "alvo", alvo, "erro", err)
		w.Header().Set("Content-Type", "application/json")
		http.Error(w, `{"erro":"instância de destino indisponível"}`, http.StatusBadGateway)
	}
	proxy.ServeHTTP(w, reqSaida)
}
