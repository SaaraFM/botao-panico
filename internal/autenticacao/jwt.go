// Package autenticacao implementa geração e validação de JSON Web Tokens (JWT HS256)
// utilizando a biblioteca madura github.com/golang-jwt/jwt/v5, com imposição explícita
// do algoritmo aceito (defesa contra "alg":"none"), checagem de expiração, emissor e escopos
// OAuth2 (Semana 15 CIT7219).
package autenticacao

import (
	"context"
	"errors"
	"strings"

	"github.com/golang-jwt/jwt/v5"
)

// Erros de validação JWT — mapeados para HTTP 401 Unauthorized pelo middleware HTTP.
var (
	ErrFormatoInvalido    = errors.New("autenticacao: token JWT não possui o formato header.payload.assinatura")
	ErrAlgoritmoInvalido  = errors.New("autenticacao: algoritmo do token não é HS256")
	ErrAssinaturaInvalida = errors.New("autenticacao: assinatura do token não confere")
	ErrTokenExpirado      = errors.New("autenticacao: token expirado")
)

type chaveContextoJWT int

const chaveClaimsContexto chaveContextoJWT = 0

// Claims reúne as declarações padrão RFC 7519 (via jwt.RegisteredClaims) e escopos OAuth2.
type Claims struct {
	Scope string `json:"scope,omitempty"`
	jwt.RegisteredClaims
}

// HasScope verifica se o escopo exato está presente na lista separada por espaços.
func (c Claims) HasScope(escopo string) bool {
	if escopo == "" {
		return true
	}
	for _, s := range strings.Fields(c.Scope) {
		if s == escopo {
			return true
		}
	}
	return false
}

// InjetarClaims associa as claims validadas ao context.Context da requisição.
func InjetarClaims(ctx context.Context, claims Claims) context.Context {
	return context.WithValue(ctx, chaveClaimsContexto, claims)
}

// ClaimsDoContexto recupera as claims JWT do context.Context, quando autenticado via Bearer JWT.
func ClaimsDoContexto(ctx context.Context) (Claims, bool) {
	if ctx == nil {
		return Claims{}, false
	}
	c, ok := ctx.Value(chaveClaimsContexto).(Claims)
	return c, ok
}

// Assinar gera um JWT assinado com HMAC-SHA256 (HS256) usando github.com/golang-jwt/jwt/v5.
func Assinar(claims Claims, segredo []byte) (string, error) {
	if len(segredo) == 0 {
		return "", errors.New("autenticacao: segredo JWT não pode ser vazio")
	}
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return token.SignedString(segredo)
}

// Verificar valida um JWT HS256 usando github.com/golang-jwt/jwt/v5.
// O algoritmo aceito é imposto explicitamente no keyFunc (rejeitando "alg":"none" e outros).
func Verificar(tokenStr string, segredo []byte) (Claims, error) {
	if len(segredo) == 0 {
		return Claims{}, ErrAssinaturaInvalida
	}

	var claims Claims
	keyFunc := func(t *jwt.Token) (any, error) {
		// Imposição estrita do algoritmo pelo verificador (nunca confia no header do token).
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok || t.Method.Alg() != jwt.SigningMethodHS256.Alg() {
			return nil, ErrAlgoritmoInvalido
		}
		return segredo, nil
	}

	_, err := jwt.ParseWithClaims(tokenStr, &claims, keyFunc, jwt.WithExpirationRequired())
	if err != nil {
		switch {
		case errors.Is(err, ErrAlgoritmoInvalido):
			return Claims{}, ErrAlgoritmoInvalido
		case errors.Is(err, jwt.ErrTokenExpired):
			return Claims{}, ErrTokenExpirado
		case errors.Is(err, jwt.ErrTokenSignatureInvalid):
			return Claims{}, ErrAssinaturaInvalida
		case errors.Is(err, jwt.ErrTokenMalformed):
			return Claims{}, ErrFormatoInvalido
		default:
			return Claims{}, err
		}
	}

	return claims, nil
}
