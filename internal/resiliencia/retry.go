package resiliencia

import (
	"context"
	"log/slog"
	"time"
)

// OpcoesRetry configura retentativas com backoff exponencial seletivo.
type OpcoesRetry struct {
	Nome           string
	MaxTentativas  int
	BackoffInicial time.Duration
	BackoffMaximo  time.Duration
	DeveRetentar   func(error) bool
}

// ExecutarComRetry executa `fn` até MaxTentativas vezes, aplicando backoff exponencial
// apenas para erros transitórios aprovados por DeveRetentar e respeitando o deadline do ctx.
func ExecutarComRetry(ctx context.Context, opts OpcoesRetry, fn func() error) error {
	tentativas := opts.MaxTentativas
	if tentativas <= 0 {
		tentativas = 1
	}
	backoff := opts.BackoffInicial
	if backoff <= 0 {
		backoff = 100 * time.Millisecond
	}
	backoffMax := opts.BackoffMaximo
	if backoffMax <= 0 {
		backoffMax = 2 * time.Second
	}

	var ultimoErro error
	for tentativa := 1; tentativa <= tentativas; tentativa++ {
		ultimoErro = fn()
		if ultimoErro == nil {
			return nil
		}

		// Nunca re-tenta se o erro não for transitório (ex.: 400 Bad Request) ou se for a última tentativa.
		if tentativa == tentativas || (opts.DeveRetentar != nil && !opts.DeveRetentar(ultimoErro)) {
			return ultimoErro
		}

		// Se o context já expirou ou o prazo restante não comporta a espera, aborta sem estourar o timeout.
		if ctx.Err() != nil {
			return ultimoErro
		}
		if prazo, temPrazo := ctx.Deadline(); temPrazo {
			restante := time.Until(prazo)
			if restante <= backoff {
				return ultimoErro
			}
		}

		slog.Warn("retry: falha transitória, aguardando backoff",
			"operacao", opts.Nome,
			"tentativa", tentativa,
			"max_tentativas", tentativas,
			"espera_ms", backoff.Milliseconds(),
			"erro", ultimoErro.Error(),
		)

		timer := time.NewTimer(backoff)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ultimoErro
		}

		backoff *= 2
		if backoff > backoffMax {
			backoff = backoffMax
		}
	}

	return ultimoErro
}
