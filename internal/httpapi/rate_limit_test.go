package httpapi_test

import (
	"context"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/plataforma-mulher/botao-panico/internal/alerta"
	"github.com/plataforma-mulher/botao-panico/internal/armazenamento"
	"github.com/plataforma-mulher/botao-panico/internal/httpapi"
	"github.com/plataforma-mulher/botao-panico/internal/notificacao"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAPI_RateLimitEntradaPreservaRetentativaIdempotente(t *testing.T) {
	repo, err := armazenamento.AbrirSQLite(context.Background(), "file:"+filepath.Join(t.TempDir(), "rl.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = repo.Fechar() })

	servico := alerta.NovoServico(repo, notificacao.NovoDespachante(notificadorInstantaneo{}), nil, time.Second)
	h := httpapi.NovoServidorComOpcoes(servico, httpapi.OpcoesServidor{
		ChaveServico:                  chaveServicoTeste,
		RateLimitMax:                  2,
		RateLimitJanela:               time.Minute,
		MetricasAtivas:                true,
		MetricasAcessoLocalIrrestrito: true,
	}).Rotas()

	// 1º alerta distinto -> 201
	rec1 := requisitar(h, http.MethodPost, "/alertas", pedidoValido, map[string]string{
		"X-Service-Token":   chaveServicoTeste,
		"X-Idempotency-Key": "rl-chave-0001",
	})
	assert.Equal(t, http.StatusCreated, rec1.Code)
	assert.Regexp(t, `^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$`, rec1.Header().Get("traceparent"))

	// 2º alerta distinto -> 201
	rec2 := requisitar(h, http.MethodPost, "/alertas", pedidoValido, map[string]string{
		"X-Service-Token":   chaveServicoTeste,
		"X-Idempotency-Key": "rl-chave-0002",
	})
	assert.Equal(t, http.StatusCreated, rec2.Code)

	// Retentativa legítima da chave 1 mesmo no limite -> 200 OK (não bloqueada)
	recReplay := requisitar(h, http.MethodPost, "/alertas", pedidoValido, map[string]string{
		"X-Service-Token":   chaveServicoTeste,
		"X-Idempotency-Key": "rl-chave-0001",
	})
	assert.Equal(t, http.StatusOK, recReplay.Code)

	// 3º alerta distinto excede o limite -> 429 Too Many Requests + Retry-After
	rec3 := requisitar(h, http.MethodPost, "/alertas", pedidoValido, map[string]string{
		"X-Service-Token":   chaveServicoTeste,
		"X-Idempotency-Key": "rl-chave-0003",
	})
	assert.Equal(t, http.StatusTooManyRequests, rec3.Code)
	assert.NotEmpty(t, rec3.Header().Get("Retry-After"))
	assert.Equal(t, httpapi.CodigoLimiteExcedido, decodificarErro(t, rec3).Codigo)
}
