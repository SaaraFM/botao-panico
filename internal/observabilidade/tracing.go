package observabilidade

import (
	"context"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	sdkresource "go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// IniciarTracing configura spans OpenTelemetry e exportação OTLP/gRPC. Endpoint vazio
// mantém o SDK ativo sem exportador; em Compose, Jaeger fornece o endpoint local.
func IniciarTracing(ctx context.Context, servico, endpoint string) (*sdktrace.TracerProvider, error) {
	if endpoint = strings.TrimSpace(endpoint); endpoint == "" {
		return nil, nil
	}
	res, err := sdkresource.New(ctx, sdkresource.WithAttributes(attribute.String("service.name", servico)))
	if err != nil {
		return nil, err
	}

	opcoes := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.AlwaysSample())),
	}
	exportador, err := otlptracegrpc.New(ctx,
		otlptracegrpc.WithEndpoint(endpoint),
		otlptracegrpc.WithInsecure(),
	)
	if err != nil {
		return nil, err
	}
	opcoes = append(opcoes, sdktrace.WithBatcher(exportador))

	provedor := sdktrace.NewTracerProvider(opcoes...)
	otel.SetTracerProvider(provedor)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
	return provedor, nil
}
