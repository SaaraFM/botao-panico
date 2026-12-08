// Service Registry independente para descoberta de instâncias do Botão de Pânico (Semana 16 CIT7219).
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
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))

	porta := os.Getenv("REGISTRY_PORT")
	if porta == "" {
		porta = "9500"
	}

	intervalo := 5 * time.Second
	if raw := os.Getenv("HEALTH_INTERVAL"); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			intervalo = d
		}
	}

	reg := discovery.NovoRegistro()
	verificador := discovery.NovoVerificadorSaude(reg, intervalo)

	ctx, parar := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer parar()

	go verificador.Iniciar(ctx)

	srv := &http.Server{
		Addr:              ":" + porta,
		Handler:           discovery.NovoServidor(reg).Rotas(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		slog.Info("service registry ouvindo", "porta", porta, "intervalo_health", intervalo.String())
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("registry encerrado com erro", "erro", err)
			parar()
		}
	}()

	<-ctx.Done()
	ctxDesligar, cancelar := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelar()
	_ = srv.Shutdown(ctxDesligar)
	slog.Info("service registry encerrado graciosamente")
}
