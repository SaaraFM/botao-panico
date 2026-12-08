package resiliencia_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/plataforma-mulher/botao-panico/internal/resiliencia"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRetry_SucessoAposFalhasTransitorias(t *testing.T) {
	errTransitorio := errors.New("timeout temporário")
	tentativas := 0

	err := resiliencia.ExecutarComRetry(context.Background(), resiliencia.OpcoesRetry{
		Nome:           "teste-transitorio",
		MaxTentativas:  3,
		BackoffInicial: 10 * time.Millisecond,
		DeveRetentar:   func(err error) bool { return errors.Is(err, errTransitorio) },
	}, func() error {
		tentativas++
		if tentativas < 3 {
			return errTransitorio
		}
		return nil
	})

	require.NoError(t, err)
	assert.Equal(t, 3, tentativas)
}

func TestRetry_NaoRetentaErroDeNegocio(t *testing.T) {
	errNegocio := errors.New("400 bad request")
	tentativas := 0

	err := resiliencia.ExecutarComRetry(context.Background(), resiliencia.OpcoesRetry{
		Nome:           "teste-negocio",
		MaxTentativas:  3,
		BackoffInicial: 10 * time.Millisecond,
		DeveRetentar:   func(err error) bool { return !errors.Is(err, errNegocio) },
	}, func() error {
		tentativas++
		return errNegocio
	})

	require.ErrorIs(t, err, errNegocio)
	assert.Equal(t, 1, tentativas, "erro de negócio não deve sofrer retry")
}

func TestRetry_RespeitaCancelamentoContexto(t *testing.T) {
	errTransitorio := errors.New("conexão recusada")
	ctx, cancelar := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancelar()

	tentativas := 0
	err := resiliencia.ExecutarComRetry(ctx, resiliencia.OpcoesRetry{
		Nome:           "teste-ctx",
		MaxTentativas:  5,
		BackoffInicial: 100 * time.Millisecond,
		DeveRetentar:   func(error) bool { return true },
	}, func() error {
		tentativas++
		return errTransitorio
	})

	require.ErrorIs(t, err, errTransitorio)
	assert.Equal(t, 1, tentativas, "não deve esperar backoff maior que o deadline restante do contexto")
}
