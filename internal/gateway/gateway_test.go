package gateway_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/plataforma-mulher/botao-panico/internal/discovery"
	"github.com/plataforma-mulher/botao-panico/internal/gateway"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRoundRobin_AlternaInstancias(t *testing.T) {
	rr := gateway.NovoRoundRobin()
	insts := []string{"http://a:8081", "http://b:8082"}

	a, err := rr.Escolher("botao-panico", insts)
	require.NoError(t, err)
	b, err := rr.Escolher("botao-panico", insts)
	require.NoError(t, err)
	c, err := rr.Escolher("botao-panico", insts)
	require.NoError(t, err)

	assert.Equal(t, "http://a:8081", a)
	assert.Equal(t, "http://b:8082", b)
	assert.Equal(t, "http://a:8081", c)
}

func TestMenosConexoes_BalanceiaELibera(t *testing.T) {
	lc := gateway.NovoMenosConexoes()
	insts := []string{"http://a:8081", "http://b:8082"}

	p1, err := lc.Escolher("botao-panico", insts)
	require.NoError(t, err)
	assert.Equal(t, "http://a:8081", p1)

	p2, err := lc.Escolher("botao-panico", insts)
	require.NoError(t, err)
	assert.Equal(t, "http://b:8082", p2)

	lc.Liberar("botao-panico", p1)
	p3, err := lc.Escolher("botao-panico", insts)
	require.NoError(t, err)
	assert.Equal(t, "http://a:8081", p3)
}

func TestGateway_EncaminhaPreservandoHeadersEBalanceia(t *testing.T) {
	var hits1, hits2 atomic.Int32

	b1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits1.Add(1)
		assert.Equal(t, "chave-s2s-teste", r.Header.Get("X-Service-Token"))
		assert.Equal(t, "idem-123", r.Header.Get("X-Idempotency-Key"))
		assert.NotEmpty(t, r.Header.Get("X-Correlation-ID"))
		assert.Regexp(t, `^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$`, r.Header.Get("traceparent"))
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"instancia":"b1"}`))
	}))
	defer b1.Close()

	b2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits2.Add(1)
		assert.Equal(t, "chave-s2s-teste", r.Header.Get("X-Service-Token"))
		assert.Regexp(t, `^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$`, r.Header.Get("traceparent"))
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"instancia":"b2"}`))
	}))
	defer b2.Close()

	reg := discovery.NovoRegistro()
	regSrv := httptest.NewServer(discovery.NovoServidor(reg).Rotas())
	defer regSrv.Close()

	cli := discovery.NovoCliente(regSrv.URL)
	require.NoError(t, cli.Registrar(context.Background(), discovery.Instancia{Service: "botao-panico", Addr: b1.URL}))
	require.NoError(t, cli.Registrar(context.Background(), discovery.Instancia{Service: "botao-panico", Addr: b2.URL}))

	gw := gateway.Novo([]gateway.Rota{
		{PrefixoCaminho: "/alertas", Servico: "botao-panico"},
	}, cli, gateway.NovoRoundRobin())
	gwSrv := httptest.NewServer(gw)
	defer gwSrv.Close()

	for i := 0; i < 2; i++ {
		req, err := http.NewRequest(http.MethodPost, gwSrv.URL+"/alertas", nil)
		require.NoError(t, err)
		req.Header.Set("X-Service-Token", "chave-s2s-teste")
		req.Header.Set("X-Idempotency-Key", "idem-123")

		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		resp.Body.Close()
		assert.Equal(t, http.StatusCreated, resp.StatusCode)
	}

	assert.Equal(t, int32(1), hits1.Load())
	assert.Equal(t, int32(1), hits2.Load())

	// Rota não mapeada retorna 404
	resp404, err := http.Get(gwSrv.URL + "/desconhecida")
	require.NoError(t, err)
	resp404.Body.Close()
	assert.Equal(t, http.StatusNotFound, resp404.StatusCode)
}
