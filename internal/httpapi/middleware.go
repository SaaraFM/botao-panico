package httpapi

import (
	"crypto/subtle"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/plataforma-mulher/botao-panico/internal/autenticacao"
	"github.com/plataforma-mulher/botao-panico/internal/observabilidade"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// gravadorStatus armazena o status HTTP e a quantidade de bytes enviados para observabilidade.
type gravadorStatus struct {
	http.ResponseWriter
	status int
	bytes  int64
}

func (g *gravadorStatus) WriteHeader(status int) {
	g.status = status
	g.ResponseWriter.WriteHeader(status)
}

func (g *gravadorStatus) Write(b []byte) (int, error) {
	if g.status == 0 {
		g.status = http.StatusOK
	}
	n, err := g.ResponseWriter.Write(b)
	g.bytes += int64(n)
	return n, err
}

// LoggingMiddleware intercepta requisições HTTP e registra logs estruturados e métricas Prometheus.
// Propaga o Correlation ID via cabeçalhos e context.Context sem expor dados pessoais ou credenciais.
func LoggingMiddleware(proximo http.Handler, metricas ...*observabilidade.Metricas) http.Handler {
	var m *observabilidade.Metricas
	if len(metricas) > 0 {
		m = metricas[0]
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		inicio := time.Now()
		rota := observabilidade.NormalizarRota(r.URL.Path)

		corrID := r.Header.Get("X-Correlation-ID")
		if corrID == "" {
			corrID = r.Header.Get("X-Request-ID")
		}
		corrID = observabilidade.ExtrairOuGerarCorrelationID(corrID)
		ctxExtraido := otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		ctxComRastreio := observabilidade.InjetarCorrelationID(ctxExtraido, corrID)
		ctxComRastreio, span := otel.Tracer("botao-panico/http").Start(
			ctxComRastreio,
			r.Method+" "+rota,
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				attribute.String("http.request.method", r.Method),
				attribute.String("http.route", rota),
			),
		)
		defer span.End()
		traceparent := observabilidade.ObterTraceparent(ctxComRastreio)

		w.Header().Set("X-Request-ID", corrID)
		w.Header().Set("X-Correlation-ID", corrID)

		otel.GetTextMapPropagator().Inject(ctxComRastreio, propagation.HeaderCarrier(w.Header()))
		w.Header().Set("traceparent", traceparent)
		r = r.WithContext(ctxComRastreio)

		rec := &gravadorStatus{ResponseWriter: w, status: http.StatusOK}
		proximo.ServeHTTP(rec, r)

		duracao := time.Since(inicio)
		span.SetAttributes(attribute.Int("http.response.status_code", rec.status))
		if rec.status >= http.StatusBadRequest {
			span.SetStatus(codes.Error, http.StatusText(rec.status))
		}

		if m != nil {
			m.RegistrarRequisicaoHTTP(r.Method, rota, rec.status, duracao.Seconds())
		}

		attrs := []any{
			"correlation_id", corrID,
			"request_id", corrID,
			"metodo", r.Method,
			"rota", rota,
			"status", rec.status,
			"duracao_ms", duracao.Milliseconds(),
			"bytes", rec.bytes,
		}
		if span.SpanContext().IsValid() {
			attrs = append(attrs, "trace_id", span.SpanContext().TraceID().String())
		}
		slog.Info("http_request", attrs...)
	})
}

// corsMiddleware aplica os cabeçalhos CORS necessários para o frontend React local.
func corsMiddleware(proximo http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Service-Token, X-Idempotency-Key, X-Request-ID, X-Correlation-ID, traceparent")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		proximo.ServeHTTP(w, r)
	})
}

// isLocalhost verifica se a requisição é originada da máquina local (127.0.0.1, ::1 ou localhost).
func isLocalhost(remoteAddr string) bool {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	return host == "127.0.0.1" || host == "::1" || host == "localhost"
}

// extrairToken obtém a credencial enviada via X-Service-Token ou Authorization: Bearer.
func extrairToken(r *http.Request) string {
	if tok := strings.TrimSpace(r.Header.Get("X-Service-Token")); tok != "" {
		return tok
	}
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(auth) > 7 && strings.EqualFold(auth[:7], "bearer ") {
		return strings.TrimSpace(auth[7:])
	}
	return ""
}

// validarTokenConstante compara o token recebido com a credencial esperada em tempo constante,
// mitigando ataques de temporização (timing attacks).
func validarTokenConstante(fornecido, esperado string) bool {
	if len(esperado) == 0 {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(fornecido), []byte(esperado)) == 1
}

// autenticar protege endpoints sensíveis, rejeitando requisições sem credenciais válidas.
func (s *Servidor) autenticar(proximo http.HandlerFunc) http.HandlerFunc {
	return s.autenticarComEscopo("", proximo)
}

// autenticarComEscopo valida S2S (X-Service-Token / Bearer SERVICE_KEY, mantendo 100% de
// compatibilidade com a Plataforma da Mulher) ou JWT HS256 (Authorization: Bearer <jwt>)
// com verificação de expiração, issuer e escopo (401 vs 403).
func (s *Servidor) autenticarComEscopo(escopo string, proximo http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Se nenhuma credencial foi configurada nesta instância (ex.: dev/testes locais sem auth), repassa
		if s.chaveServico == "" && len(s.jwtSegredo) == 0 {
			proximo(w, r)
			return
		}

		// 1. Caminho S2S explícito via X-Service-Token (contrato exato da Plataforma da Mulher)
		if tokServico := strings.TrimSpace(r.Header.Get("X-Service-Token")); tokServico != "" {
			if s.aceitarChaveEstatica && s.chaveServico != "" && validarTokenConstante(tokServico, s.chaveServico) {
				proximo(w, r)
				return
			}
			responderNaoAutorizado(w, "autenticação obrigatória: credencial de serviço inválida")
			return
		}

		// 2. Caminho Authorization: Bearer (aceita chave S2S legada quando habilitada ou JWT HS256)
		auth := strings.TrimSpace(r.Header.Get("Authorization"))
		if len(auth) > 7 && strings.EqualFold(auth[:7], "bearer ") {
			bearer := strings.TrimSpace(auth[7:])
			if bearer != "" {
				if s.aceitarChaveEstatica && s.chaveServico != "" && validarTokenConstante(bearer, s.chaveServico) {
					proximo(w, r)
					return
				}
				if len(s.jwtSegredo) > 0 {
					claims, err := autenticacao.Verificar(bearer, s.jwtSegredo)
					if err != nil {
						responderNaoAutorizado(w, "token de acesso inválido ou expirado")
						return
					}
					if s.jwtIssuer == "" || claims.Issuer != s.jwtIssuer {
						responderNaoAutorizado(w, "token de acesso emitido por emissor não reconhecido")
						return
					}
					if claims.Subject == "" {
						responderNaoAutorizado(w, "token de acesso sem identidade de sujeito")
						return
					}
					if _, permitido := s.jwtSubjects[claims.Subject]; !permitido {
						responderNaoAutorizado(w, "identidade de sujeito não autorizada")
						return
					}
					if escopo != "" && !claims.HasScope(escopo) {
						w.Header().Set("WWW-Authenticate", `Bearer realm="botao-panico", error="insufficient_scope", scope="`+escopo+`"`)
						responderJSON(w, http.StatusForbidden, RespostaErro{
							Erro:   "acesso negado: token válido, mas sem o escopo exigido",
							Codigo: CodigoProibido,
						})
						return
					}
					ctx := autenticacao.InjetarClaims(r.Context(), claims)
					proximo(w, r.WithContext(ctx))
					return
				}
			}
		}

		responderNaoAutorizado(w, "autenticação obrigatória: credencial de serviço ausente ou inválida")
	}
}

func responderNaoAutorizado(w http.ResponseWriter, msg string) {
	w.Header().Set("WWW-Authenticate", `Bearer realm="botao-panico", error="invalid_token"`)
	responderJSON(w, http.StatusUnauthorized, RespostaErro{
		Erro:   msg,
		Codigo: CodigoNaoAutorizado,
	})
}
