package httpapi_test

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/plataforma-mulher/botao-panico/internal/alerta"
	"github.com/plataforma-mulher/botao-panico/internal/armazenamento"
	"github.com/plataforma-mulher/botao-panico/internal/autenticacao"
	"github.com/plataforma-mulher/botao-panico/internal/httpapi"
	"github.com/plataforma-mulher/botao-panico/internal/notificacao"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func novoServidorComJWTES2S(t *testing.T, chaveServico, jwtSegredo, jwtIssuer string, aceitarChaveEstatica ...bool) http.Handler {
	t.Helper()
	repo, err := armazenamento.AbrirSQLite(context.Background(), "file:"+filepath.Join(t.TempDir(), "jwt.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = repo.Fechar() })

	aceitarEstatica := false
	if len(aceitarChaveEstatica) > 0 {
		aceitarEstatica = aceitarChaveEstatica[0]
	}

	servico := alerta.NovoServico(repo, notificacao.NovoDespachante(notificadorInstantaneo{}), nil, time.Second)
	return httpapi.NovoServidorComOpcoes(servico, httpapi.OpcoesServidor{
		ChaveServico:                  chaveServico,
		AceitarChaveEstatica:          &aceitarEstatica,
		JWTSegredo:                    jwtSegredo,
		JWTIssuer:                     jwtIssuer,
		JWTSubjects:                   []string{"servico-auditoria", "edge-panic-alert"},
		MetricasAtivas:                true,
		MetricasAcessoLocalIrrestrito: true,
	}).Rotas()
}

func TestAPI_JWTComEscopos401e403(t *testing.T) {
	segredo := "segredo-jwt-integracao-teste-123456"
	issuer := "auth-plataforma"
	h := novoServidorComJWTES2S(t, chaveServicoTeste, segredo, issuer)

	// Token apenas de leitura
	tokLeitura, err := autenticacao.Assinar(autenticacao.Claims{
		Scope: "alertas:leitura",
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    issuer,
			Subject:   "servico-auditoria",
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Minute)),
		},
	}, []byte(segredo))
	require.NoError(t, err)

	// Leitura permitida (200)
	rec := requisitar(h, http.MethodGet, "/alertas", "", map[string]string{
		"Authorization": "Bearer " + tokLeitura,
	})
	assert.Equal(t, http.StatusOK, rec.Code)

	// Escrita negada por falta de escopo (403 Forbidden)
	rec = requisitar(h, http.MethodPost, "/alertas", pedidoValido, map[string]string{
		"Authorization":     "Bearer " + tokLeitura,
		"X-Idempotency-Key": "jwt-sem-escopo-escrita-01",
	})
	assert.Equal(t, http.StatusForbidden, rec.Code)
	assert.Equal(t, httpapi.CodigoProibido, decodificarErro(t, rec).Codigo)

	// Token com escopo de escrita (201 Created)
	tokEscrita, err := autenticacao.Assinar(autenticacao.Claims{
		Scope: "alertas:leitura alertas:escrita",
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    issuer,
			Subject:   "edge-panic-alert",
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Minute)),
		},
	}, []byte(segredo))
	require.NoError(t, err)

	rec = requisitar(h, http.MethodPost, "/alertas", pedidoValido, map[string]string{
		"Authorization":     "Bearer " + tokEscrita,
		"X-Idempotency-Key": "jwt-com-escopo-escrita-01",
	})
	assert.Equal(t, http.StatusCreated, rec.Code)

	// Token expirado -> 401 Unauthorized
	tokExpirado, err := autenticacao.Assinar(autenticacao.Claims{
		Scope: "alertas:escrita",
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    issuer,
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(-time.Minute)),
		},
	}, []byte(segredo))
	require.NoError(t, err)

	rec = requisitar(h, http.MethodPost, "/alertas", pedidoValido, map[string]string{
		"Authorization":     "Bearer " + tokExpirado,
		"X-Idempotency-Key": "jwt-expirado-01",
	})
	assert.Equal(t, http.StatusUnauthorized, rec.Code)
	assert.Equal(t, httpapi.CodigoNaoAutorizado, decodificarErro(t, rec).Codigo)

	// Token com issuer incorreto -> 401 Unauthorized
	tokOutroIssuer, err := autenticacao.Assinar(autenticacao.Claims{
		Scope: "alertas:escrita",
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    "emissor-desconhecido",
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Minute)),
		},
	}, []byte(segredo))
	require.NoError(t, err)

	rec = requisitar(h, http.MethodPost, "/alertas", pedidoValido, map[string]string{
		"Authorization":     "Bearer " + tokOutroIssuer,
		"X-Idempotency-Key": "jwt-issuer-errado-01",
	})
	assert.Equal(t, http.StatusUnauthorized, rec.Code)

	tokSujeitoNaoAutorizado, err := autenticacao.Assinar(autenticacao.Claims{
		Scope: "alertas:escrita",
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    issuer,
			Subject:   "sujeito-desconhecido",
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Minute)),
		},
	}, []byte(segredo))
	require.NoError(t, err)
	rec = requisitar(h, http.MethodPost, "/alertas", pedidoValido, map[string]string{
		"Authorization":     "Bearer " + tokSujeitoNaoAutorizado,
		"X-Idempotency-Key": "jwt-sujeito-nao-autorizado-01",
	})
	assert.Equal(t, http.StatusUnauthorized, rec.Code)
}

func TestAPI_ModoEstritoSomenteJWTRejeitaChaveEstatica(t *testing.T) {
	segredo := "segredo-jwt-estrito-teste-123456"
	h := novoServidorComJWTES2S(t, chaveServicoTeste, segredo, "auth-plataforma", false)

	// Desabilitar a chave estática não pode desabilitar a autenticação inteira.
	hSemJWT := novoServidorComJWTES2S(t, chaveServicoTeste, "", "", false)
	recSemCredencial := requisitar(hSemJWT, http.MethodPost, "/alertas", pedidoValido, map[string]string{
		"X-Idempotency-Key": "estrito-sem-jwt-sem-credencial-01",
	})
	assert.Equal(t, http.StatusUnauthorized, recSemCredencial.Code)

	// Com ACEITAR_CHAVE_ESTATICA=false, X-Service-Token estático é rejeitado com 401
	rec := requisitar(h, http.MethodPost, "/alertas", pedidoValido, map[string]string{
		"X-Service-Token":   chaveServicoTeste,
		"X-Idempotency-Key": "estrito-rejeita-static-01",
	})
	assert.Equal(t, http.StatusUnauthorized, rec.Code)

	// Mas JWT válido com escopo funciona normalmente (201)
	tok, err := autenticacao.Assinar(autenticacao.Claims{
		Scope: "alertas:escrita",
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    "auth-plataforma",
			Subject:   "edge-panic-alert",
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Minute)),
		},
	}, []byte(segredo))
	require.NoError(t, err)

	recJWT := requisitar(h, http.MethodPost, "/alertas", pedidoValido, map[string]string{
		"Authorization":     "Bearer " + tok,
		"X-Idempotency-Key": "estrito-aceita-jwt-01",
	})
	assert.Equal(t, http.StatusCreated, recJWT.Code)
}

// TestAPI_ContratoPlataformaDaMulherPreservadoComJWTAtivo reproduz o contrato HTTP da Edge Function
// com autenticação JWT estrita, identidade permitida e escopo de escrita.
func TestAPI_ContratoPlataformaDaMulherPreservadoComJWTAtivo(t *testing.T) {
	segredo := "segredo-jwt-ativo-simultaneo-1234"
	issuer := "plataforma-mulher"
	h := novoServidorComJWTES2S(t, chaveServicoTeste, segredo, issuer, false)
	tokenServico, err := autenticacao.Assinar(autenticacao.Claims{
		Scope: "alertas:escrita",
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    issuer,
			Subject:   "edge-panic-alert",
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Minute)),
		},
	}, []byte(segredo))
	require.NoError(t, err)

	chaveIdemp := "550e8400-e29b-41d4-a716-446655440099"
	payloadPlataforma := `{
		"chave_idempotencia": "550e8400-e29b-41d4-a716-446655440099",
		"usuaria_id": "550e8400-e29b-41d4-a716-446655440000",
		"nivel": "alto",
		"mensagem": "",
		"local": {"latitude": -28.9346, "longitude": -49.4957},
		"silencioso": false
	}`

	headersPlataforma := map[string]string{
		"Authorization":     "Bearer " + tokenServico,
		"X-Idempotency-Key": chaveIdemp,
	}

	// 1. Primeiro acionamento: 201 Created com campos esperados pela Edge Function
	rec1 := requisitar(h, http.MethodPost, "/alertas", payloadPlataforma, headersPlataforma)
	require.Equal(t, http.StatusCreated, rec1.Code, rec1.Body.String())

	var resp1 map[string]any
	require.NoError(t, json.Unmarshal(rec1.Body.Bytes(), &resp1))
	assert.NotEmpty(t, resp1["id"])
	assert.Equal(t, "concluido", resp1["status"])
	assert.IsType(t, []any{}, resp1["notificacoes"])

	// 2. Retentativa idêntica: 200 OK + X-Idempotent-Replay: true
	rec2 := requisitar(h, http.MethodPost, "/alertas", payloadPlataforma, headersPlataforma)
	require.Equal(t, http.StatusOK, rec2.Code)
	assert.Equal(t, "true", rec2.Header().Get("X-Idempotent-Replay"))

	var resp2 map[string]any
	require.NoError(t, json.Unmarshal(rec2.Body.Bytes(), &resp2))
	assert.Equal(t, true, resp2["replay"])
	assert.Equal(t, resp1["id"], resp2["id"])

	// 3. Conflito de idempotência: 409 Conflict
	payloadAlterado := `{
		"chave_idempotencia": "550e8400-e29b-41d4-a716-446655440099",
		"usuaria_id": "550e8400-e29b-41d4-a716-446655440000",
		"nivel": "critico",
		"mensagem": "alterado",
		"local": {"latitude": -28.9346, "longitude": -49.4957},
		"silencioso": true
	}`
	rec3 := requisitar(h, http.MethodPost, "/alertas", payloadAlterado, headersPlataforma)
	assert.Equal(t, http.StatusConflict, rec3.Code)

	// 4. Chave estática legada: 401 Unauthorized no modo estrito
	rec4 := requisitar(h, http.MethodPost, "/alertas", payloadPlataforma, map[string]string{
		"X-Service-Token":   "chave-incorreta",
		"X-Idempotency-Key": chaveIdemp,
	})
	assert.Equal(t, http.StatusUnauthorized, rec4.Code)
}
