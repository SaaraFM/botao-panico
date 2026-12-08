package discovery_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/plataforma-mulher/botao-panico/internal/discovery"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRegistro_CadastroRemocaoEFiltroSaude(t *testing.T) {
	reg := discovery.NovoRegistro()
	reg.Register(discovery.Instancia{Service: "botao-panico", Addr: "http://localhost:8082"})
	reg.Register(discovery.Instancia{Service: "botao-panico", Addr: "http://localhost:8081"})

	assert.Equal(t, []string{"http://localhost:8081", "http://localhost:8082"}, reg.Instances("botao-panico"))
	assert.Equal(t, []string{"botao-panico"}, reg.Services())
	assert.True(t, reg.IsHealthy("botao-panico", "http://localhost:8081"))

	reg.SetHealthy("botao-panico", "http://localhost:8081", false)
	assert.False(t, reg.IsHealthy("botao-panico", "http://localhost:8081"))
	assert.Equal(t, []string{"http://localhost:8082"}, reg.Instances("botao-panico"))

	reg.Deregister(discovery.Instancia{Service: "botao-panico", Addr: "http://localhost:8082"})
	assert.Empty(t, reg.Instances("botao-panico"))
}

func TestVerificadorSaude_AtualizaEstado(t *testing.T) {
	var saudavel atomic.Bool
	saudavel.Store(true)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" && saudavel.Load() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	reg := discovery.NovoRegistro()
	reg.Register(discovery.Instancia{Service: "botao-panico", Addr: srv.URL})

	verificador := discovery.NovoVerificadorSaude(reg, 50*time.Millisecond)
	verificador.VerificarTodas(context.Background())
	assert.True(t, reg.IsHealthy("botao-panico", srv.URL))

	saudavel.Store(false)
	verificador.VerificarTodas(context.Background())
	assert.False(t, reg.IsHealthy("botao-panico", srv.URL))
	assert.Empty(t, reg.Instances("botao-panico"))
}

func TestClienteEServidor_FluxoCompleto(t *testing.T) {
	reg := discovery.NovoRegistro()
	srv := httptest.NewServer(discovery.NovoServidor(reg).Rotas())
	defer srv.Close()

	cli := discovery.NovoCliente(srv.URL)
	ctx := context.Background()

	inst := discovery.Instancia{Service: "botao-panico", Addr: "http://localhost:8081"}
	require.NoError(t, cli.Registrar(ctx, inst))

	insts, err := cli.Buscar(ctx, "botao-panico")
	require.NoError(t, err)
	assert.Equal(t, []string{"http://localhost:8081"}, insts)

	require.NoError(t, cli.Remover(ctx, inst))
	insts, err = cli.Buscar(ctx, "botao-panico")
	require.NoError(t, err)
	assert.Empty(t, insts)
}
