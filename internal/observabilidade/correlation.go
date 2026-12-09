package observabilidade

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"regexp"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

type chaveContexto string

const (
	chaveCorrelationID chaveContexto = "correlation_id"
	chaveTraceparent   chaveContexto = "traceparent"
)

// regexCorrelationID valida identificadores seguros (alfanumérico, hífen, underline e ponto).
// Evita injeção de cabeçalhos, quebras de linha ou caracteres perigosos em logs estruturados.
var regexCorrelationID = regexp.MustCompile(`^[a-zA-Z0-9_\-\.]{1,128}$`)

// regexTraceparent valida o formato W3C Trace Context: 00-<32hex>-<16hex>-<2hex>.
var regexTraceparent = regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$`)

// ExtrairOuGerarCorrelationID valida e sanitiza o identificador recebido externamente.
// Se estiver vazio, for inválido ou exceder 128 caracteres, gera um novo identificador seguro.
func ExtrairOuGerarCorrelationID(raw string) string {
	limpo := strings.TrimSpace(raw)
	if limpo != "" && len(limpo) <= 128 && regexCorrelationID.MatchString(limpo) {
		return limpo
	}
	return GerarCorrelationID()
}

// GerarCorrelationID cria um identificador criptograficamente seguro no formato trace-<16-hex>.
func GerarCorrelationID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return "trace-" + hex.EncodeToString(b)
}

// InjetarCorrelationID associa o correlation ID ao context.Context.
func InjetarCorrelationID(ctx context.Context, id string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	idValido := ExtrairOuGerarCorrelationID(id)
	return context.WithValue(ctx, chaveCorrelationID, idValido)
}

// ObterCorrelationID extrai o correlation ID do context.Context ou gera um novo caso ausente.
func ObterCorrelationID(ctx context.Context) string {
	if ctx != nil {
		if val, ok := ctx.Value(chaveCorrelationID).(string); ok && val != "" {
			return val
		}
	}
	return GerarCorrelationID()
}

// ExtrairOuGerarTraceparent valida um traceparent W3C recebido ou gera um novo válido.
func ExtrairOuGerarTraceparent(raw string) string {
	limpo := strings.ToLower(strings.TrimSpace(raw))
	if regexTraceparent.MatchString(limpo) {
		return limpo
	}
	return GerarTraceparent()
}

// GerarTraceparent cria um cabeçalho W3C traceparent (00-<trace_id>-<span_id>-01).
func GerarTraceparent() string {
	traceBytes := make([]byte, 16)
	spanBytes := make([]byte, 8)
	_, _ = rand.Read(traceBytes)
	_, _ = rand.Read(spanBytes)
	return "00-" + hex.EncodeToString(traceBytes) + "-" + hex.EncodeToString(spanBytes) + "-01"
}

// InjetarTraceparent associa o traceparent W3C ao context.Context.
func InjetarTraceparent(ctx context.Context, tp string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, chaveTraceparent, ExtrairOuGerarTraceparent(tp))
}

// ObterTraceparent extrai o traceparent W3C do context.Context ou gera um novo caso ausente.
func ObterTraceparent(ctx context.Context) string {
	if ctx != nil {
		var carrier propagation.MapCarrier = propagation.MapCarrier{}
		otel.GetTextMapPropagator().Inject(ctx, carrier)
		if tp := carrier.Get("traceparent"); tp != "" {
			return tp
		}
	}
	if ctx != nil {
		if val, ok := ctx.Value(chaveTraceparent).(string); ok && val != "" {
			return val
		}
	}
	return GerarTraceparent()
}

// ObterTraceState serializa o tracestate W3C para persistência na outbox.
func ObterTraceState(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	var carrier propagation.MapCarrier = propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	return carrier.Get("tracestate")
}

// InjetarHeadersRastreamento propaga X-Correlation-ID e traceparent nas chamadas HTTP de saída.
func InjetarHeadersRastreamento(ctx context.Context, h http.Header) {
	if h == nil {
		return
	}
	if ctx != nil {
		otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(h))
		if corrID, ok := ctx.Value(chaveCorrelationID).(string); ok && corrID != "" {
			h.Set("X-Correlation-ID", corrID)
		}
		if tp, ok := ctx.Value(chaveTraceparent).(string); ok && tp != "" && h.Get("traceparent") == "" {
			h.Set("traceparent", tp)
		}
	}
}
