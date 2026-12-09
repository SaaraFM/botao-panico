package autenticacao_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/plataforma-mulher/botao-panico/internal/autenticacao"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAssinarEVerificar_RoundTrip(t *testing.T) {
	segredo := []byte("segredo-jwt-para-testes-123456")
	agora := time.Now()
	claims := autenticacao.Claims{
		Scope: "alertas:leitura alertas:escrita",
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    "plataforma-mulher-auth",
			Subject:   "usuaria-123",
			Audience:  jwt.ClaimStrings{"botao-panico"},
			IssuedAt:  jwt.NewNumericDate(agora),
			ExpiresAt: jwt.NewNumericDate(agora.Add(time.Minute)),
		},
	}

	token, err := autenticacao.Assinar(claims, segredo)
	require.NoError(t, err)
	assert.Equal(t, 2, strings.Count(token, "."))

	obtido, err := autenticacao.Verificar(token, segredo)
	require.NoError(t, err)
	assert.Equal(t, claims.Scope, obtido.Scope)
	assert.Equal(t, claims.Issuer, obtido.Issuer)
	assert.Equal(t, claims.Subject, obtido.Subject)
	assert.Equal(t, claims.Audience, obtido.Audience)
	assert.Equal(t, claims.ExpiresAt.Unix(), obtido.ExpiresAt.Unix())
	assert.True(t, obtido.HasScope("alertas:leitura"))
	assert.True(t, obtido.HasScope("alertas:escrita"))
	assert.False(t, obtido.HasScope("alertas"))
	assert.False(t, obtido.HasScope("admin"))
}

func TestVerificar_RejeitaSegredoErrado(t *testing.T) {
	claims := autenticacao.Claims{
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   "usuaria-123",
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Minute)),
		},
	}
	token, err := autenticacao.Assinar(claims, []byte("segredo-correto-123456"))
	require.NoError(t, err)

	_, err = autenticacao.Verificar(token, []byte("segredo-errado-123456"))
	assert.ErrorIs(t, err, autenticacao.ErrAssinaturaInvalida)
}

func TestVerificar_RejeitaPayloadAdulterado(t *testing.T) {
	segredo := []byte("segredo-jwt-para-testes-123456")
	token, err := autenticacao.Assinar(autenticacao.Claims{
		Scope: "alertas:leitura",
		RegisteredClaims: jwt.RegisteredClaims{
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Minute)),
		},
	}, segredo)
	require.NoError(t, err)

	partes := strings.Split(token, ".")
	payloadBytes, err := base64.RawURLEncoding.DecodeString(partes[1])
	require.NoError(t, err)

	var adulterado autenticacao.Claims
	require.NoError(t, json.Unmarshal(payloadBytes, &adulterado))
	adulterado.Scope = "alertas:escrita"
	novoPayload, err := json.Marshal(adulterado)
	require.NoError(t, err)

	partes[1] = base64.RawURLEncoding.EncodeToString(novoPayload)
	_, err = autenticacao.Verificar(strings.Join(partes, "."), segredo)
	assert.ErrorIs(t, err, autenticacao.ErrAssinaturaInvalida)
}

func TestVerificar_RejeitaAlgNone(t *testing.T) {
	payload, err := json.Marshal(autenticacao.Claims{
		Scope: "alertas:escrita",
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   "atacante",
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Minute)),
		},
	})
	require.NoError(t, err)

	header := `{"alg":"none","typ":"JWT"}`
	forjado := base64.RawURLEncoding.EncodeToString([]byte(header)) + "." +
		base64.RawURLEncoding.EncodeToString(payload) + "."

	_, err = autenticacao.Verificar(forjado, []byte("qualquer-segredo"))
	assert.ErrorIs(t, err, autenticacao.ErrAlgoritmoInvalido)
}

func TestVerificar_RejeitaTokenExpirado(t *testing.T) {
	segredo := []byte("segredo-jwt-para-testes-123456")
	token, err := autenticacao.Assinar(autenticacao.Claims{
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   "usuaria-123",
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(-5 * time.Second)),
		},
	}, segredo)
	require.NoError(t, err)

	_, err = autenticacao.Verificar(token, segredo)
	assert.ErrorIs(t, err, autenticacao.ErrTokenExpirado)
}

func TestVerificar_RejeitaTokenSemExpiracao(t *testing.T) {
	segredo := []byte("segredo-jwt-para-testes-123456")
	token, err := autenticacao.Assinar(autenticacao.Claims{
		RegisteredClaims: jwt.RegisteredClaims{Subject: "usuaria-123"},
	}, segredo)
	require.NoError(t, err)

	_, err = autenticacao.Verificar(token, segredo)
	assert.ErrorIs(t, err, jwt.ErrTokenRequiredClaimMissing)
}

func TestVerificar_RejeitaFormatoInvalido(t *testing.T) {
	for _, caso := range []string{"", "abc", "a.b", "a.b.c.d"} {
		_, err := autenticacao.Verificar(caso, []byte("segredo-1234567890"))
		assert.ErrorIs(t, err, autenticacao.ErrFormatoInvalido)
	}
}

func TestContexto_InjetarEExtrairClaims(t *testing.T) {
	claims := autenticacao.Claims{
		Scope:            "alertas:escrita",
		RegisteredClaims: jwt.RegisteredClaims{Subject: "u-1"},
	}
	ctx := autenticacao.InjetarClaims(context.Background(), claims)

	obtido, ok := autenticacao.ClaimsDoContexto(ctx)
	require.True(t, ok)
	assert.Equal(t, claims.Subject, obtido.Subject)
	assert.Equal(t, claims.Scope, obtido.Scope)

	_, vazio := autenticacao.ClaimsDoContexto(context.Background())
	assert.False(t, vazio)
}
