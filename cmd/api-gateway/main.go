// API Gateway opcional de borda para roteamento e balanceamento de carga (Semana 16 CIT7219).
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/plataforma-mulher/botao-panico/internal/discovery"
	"github.com/plataforma-mulher/botao-panico/internal/gateway"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))

	porta := os.Getenv("GATEWAY_PORT")
	if porta == "" {
		porta = "8000"
	}
	registryURL := os.Getenv("REGISTRY_URL")
	if registryURL == "" {
		registryURL = "http://localhost:9500"
	}

	var bal gateway.Balanceador
	modoBal := os.Getenv("BALANCER")
	if modoBal == "roundrobin" {
		bal = gateway.NovoRoundRobin()
	} else {
		modoBal = "leastconn"
		bal = gateway.NovoMenosConexoes()
	}

	rotas := []gateway.Rota{
		{PrefixoCaminho: "/alertas", Servico: "botao-panico"},
		{PrefixoCaminho: "/instituicoes", Servico: "botao-panico"},
		{PrefixoCaminho: "/health", Servico: "botao-panico"},
		{PrefixoCaminho: "/status", Servico: "botao-panico"},
	}

	gw := gateway.Novo(rotas, discovery.NovoCliente(registryURL), bal)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.Handle("/", gw)

	ctx, parar := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer parar()

	srv := &http.Server{
		Addr:              ":" + porta,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		slog.Info("api-gateway ouvindo", "porta", porta, "registry_url", registryURL, "balanceador", modoBal)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("api-gateway encerrado com erro", "erro", err)
			parar()
		}
	}()

	<-ctx.Done()
	ctxDesligar, cancelar := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelar()
	_ = srv.Shutdown(ctxDesligar)
	slog.Info("api-gateway encerrado graciosamente")
}
