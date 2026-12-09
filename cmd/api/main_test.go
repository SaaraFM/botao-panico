package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/plataforma-mulher/botao-panico/internal/discovery"
	"github.com/plataforma-mulher/botao-panico/internal/gateway"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func portaLivre(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	_, port, err := net.SplitHostPort(ln.Addr().String())
	require.NoError(t, err)
	return port
}

func TestExecutarComContexto_ConfigInvalida(t *testing.T) {
	t.Setenv("EXIGIR_AUTENTICACAO", "true")
	t.Setenv("PANIC_SERVICE_KEY", "")
	t.Setenv("SERVICE_KEY", "")

	err := executarComContexto(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "PANIC_SERVICE_KEY")
}

func TestExecutarComContexto_InicializacaoEDesligamentoGracioso(t *testing.T) {
	portaHTTP := portaLivre(t)
	portaGRPC := portaLivre(t)
	caminhoBanco := filepath.Join(t.TempDir(), "cmd_api_teste.db")
	chave := "chave-secreta-cmd-api-teste-123456"

	t.Setenv("PORT", portaHTTP)
	t.Setenv("GRPC_PORT", portaGRPC)
	t.Setenv("GRPC_HOST", "127.0.0.1")
	t.Setenv("DATABASE_URL", "file:"+filepath.ToSlash(caminhoBanco))
	t.Setenv("FILAS_ATIVAS", "false")
	t.Setenv("EXTERNAL_API_URL", "")
	t.Setenv("EXIGIR_AUTENTICACAO", "true")
	t.Setenv("PANIC_SERVICE_KEY", chave)
	t.Setenv("ACEITAR_CHAVE_ESTATICA", "true")

	ctx, cancelar := context.WithCancel(context.Background())
	defer cancelar()

	errCh := make(chan error, 1)
	go func() {
		errCh <- executarComContexto(ctx)
	}()

	baseURL := fmt.Sprintf("http://127.0.0.1:%s", portaHTTP)
	client := &http.Client{Timeout: 2 * time.Second}

	// Aguarda o servidor HTTP subir e responder /healthz
	require.Eventually(t, func() bool {
		resp, err := client.Get(baseURL + "/healthz")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 5*time.Second, 50*time.Millisecond, "servidor REST deve iniciar e responder /healthz")

	// Verifica /status
	respStatus, err := client.Get(baseURL + "/status")
	require.NoError(t, err)
	respStatus.Body.Close()
	assert.Equal(t, http.StatusOK, respStatus.StatusCode)

	// Verifica que rota protegida rejeita chamada sem token
	corpoAlerta := []byte(`{"usuaria_id":"11111111-1111-4111-8111-111111111111","nivel":"alto","mensagem":"teste cmd api","local":{"latitude":-28.9346,"longitude":-49.4957},"silencioso":true}`)
	respSemAuth, err := client.Post(baseURL+"/alertas", "application/json", bytes.NewReader(corpoAlerta))
	require.NoError(t, err)
	respSemAuth.Body.Close()
	assert.Equal(t, http.StatusUnauthorized, respSemAuth.StatusCode)

	// Verifica que chamada autenticada com X-Service-Token cria alerta (contrato Plataforma da Mulher)
	req, err := http.NewRequest(http.MethodPost, baseURL+"/alertas", bytes.NewReader(corpoAlerta))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Service-Token", chave)
	req.Header.Set("X-Idempotency-Key", "cmd-api-teste-0001")

	respComAuth, err := client.Do(req)
	require.NoError(t, err)
	assert.Equal(t, http.StatusCreated, respComAuth.StatusCode)

	var body map[string]any
	errDecode := json.NewDecoder(respComAuth.Body).Decode(&body)
	respComAuth.Body.Close()
	client.CloseIdleConnections()
	require.NoError(t, errDecode)
	assert.NotEmpty(t, body["id"])

	// Verifica encerramento gracioso via cancelamento de contexto
	cancelar()
	select {
	case err := <-errCh:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("timeout aguardando encerramento gracioso de executarComContexto")
	}
}

func TestExecutarComContexto_RegistroOpcionalNoDiscoveryEGateway(t *testing.T) {
	reg := discovery.NovoRegistro()
	regSrv := httptest.NewServer(discovery.NovoServidor(reg).Rotas())
	defer regSrv.Close()

	portaHTTP := portaLivre(t)
	portaGRPC := portaLivre(t)
	caminhoBanco := filepath.Join(t.TempDir(), "cmd_api_discovery.db")
	chave := "chave-secreta-gateway-teste-123456"
	selfAddr := fmt.Sprintf("http://127.0.0.1:%s", portaHTTP)

	t.Setenv("PORT", portaHTTP)
	t.Setenv("GRPC_PORT", portaGRPC)
	t.Setenv("GRPC_HOST", "127.0.0.1")
	t.Setenv("DATABASE_URL", "file:"+filepath.ToSlash(caminhoBanco))
	t.Setenv("FILAS_ATIVAS", "false")
	t.Setenv("EXTERNAL_API_URL", "")
	t.Setenv("EXIGIR_AUTENTICACAO", "true")
	t.Setenv("PANIC_SERVICE_KEY", chave)
	t.Setenv("ACEITAR_CHAVE_ESTATICA", "true")
	t.Setenv("REGISTRY_URL", regSrv.URL)
	t.Setenv("SERVICE_ADDR", selfAddr)

	ctx, cancelar := context.WithCancel(context.Background())
	defer cancelar()

	errCh := make(chan error, 1)
	go func() {
		errCh <- executarComContexto(ctx)
	}()

	// Aguarda auto-registro no Service Registry
	require.Eventually(t, func() bool {
		return len(reg.Instances("botao-panico")) == 1
	}, 5*time.Second, 50*time.Millisecond)

	// Verifica requisição passando pelo API Gateway até a instância registrada do botão de pânico
	gw := gateway.Novo([]gateway.Rota{
		{PrefixoCaminho: "/alertas", Servico: "botao-panico"},
	}, discovery.NovoCliente(regSrv.URL), gateway.NovoMenosConexoes())
	gwSrv := httptest.NewServer(gw)
	defer gwSrv.Close()

	corpoAlerta := []byte(`{"usuaria_id":"22222222-2222-4222-8222-222222222222","nivel":"alto","mensagem":"via gateway","local":{"latitude":-28.9346,"longitude":-49.4957},"silencioso":true}`)
	req, err := http.NewRequest(http.MethodPost, gwSrv.URL+"/alertas", bytes.NewReader(corpoAlerta))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Service-Token", chave)
	req.Header.Set("X-Idempotency-Key", "cmd-api-gw-teste-0001")

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusCreated, resp.StatusCode)

	// Ao encerrar, a instância deve ser removida do Registry
	cancelar()
	select {
	case err := <-errCh:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("timeout aguardando encerramento gracioso")
	}
	assert.Empty(t, reg.Instances("botao-panico"))
}
