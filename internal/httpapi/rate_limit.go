package httpapi

import (
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// LimitadorEntradaHTTP implementa rate limiting em janela deslizante por origem
// para proteger endpoints sensíveis contra abuso, preservando retentativas legítimas
// com a mesma X-Idempotency-Key (confiabilidade em emergência).
type LimitadorEntradaHTTP struct {
	mu        sync.Mutex
	max       int
	janela    time.Duration
	registros map[string]*registroOrigem
	agoraFn   func() time.Time
}

type registroOrigem struct {
	instantes []time.Time
	chaves    map[string]time.Time
}

// NovoLimitadorEntradaHTTP cria um limitador de taxa por origem.
// Se max <= 0, opera em modo desativado (sem bloqueio).
func NovoLimitadorEntradaHTTP(max int, janela time.Duration) *LimitadorEntradaHTTP {
	if janela <= 0 {
		janela = time.Minute
	}
	return &LimitadorEntradaHTTP{
		max:       max,
		janela:    janela,
		registros: make(map[string]*registroOrigem),
		agoraFn:   time.Now,
	}
}

// Middleware envolve um handler HTTP aplicando o limite configurado.
func (l *LimitadorEntradaHTTP) Middleware(proximo http.HandlerFunc) http.HandlerFunc {
	if l == nil || l.max <= 0 {
		return proximo
	}
	return func(w http.ResponseWriter, r *http.Request) {
		origem := extrairOrigemCliente(r)
		chaveIdemp := strings.TrimSpace(r.Header.Get("X-Idempotency-Key"))
		permitido, retryAfter := l.verificar(origem, chaveIdemp)
		if !permitido {
			segundos := int(retryAfter.Seconds())
			if segundos < 1 {
				segundos = 1
			}
			w.Header().Set("Retry-After", strconv.Itoa(segundos))
			responderJSON(w, http.StatusTooManyRequests, RespostaErro{
				Erro:   "limite de requisições excedido; aguarde alguns instantes antes de tentar novamente",
				Codigo: CodigoLimiteExcedido,
			})
			return
		}
		proximo(w, r)
	}
}

func (l *LimitadorEntradaHTTP) verificar(origem, chaveIdemp string) (bool, time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()

	agora := l.agoraFn()
	corte := agora.Add(-l.janela)

	reg := l.registros[origem]
	if reg == nil {
		reg = &registroOrigem{chaves: make(map[string]time.Time)}
		l.registros[origem] = reg
	}

	// Remove timestamps expirados da janela deslizante
	validos := reg.instantes[:0]
	for _, t := range reg.instantes {
		if t.After(corte) {
			validos = append(validos, t)
		}
	}
	reg.instantes = validos

	for k, exp := range reg.chaves {
		if !exp.After(corte) {
			delete(reg.chaves, k)
		}
	}

	// Retentativa legítima da mesma X-Idempotency-Key nunca é bloqueada pelo rate limit
	if chaveIdemp != "" {
		if _, vista := reg.chaves[chaveIdemp]; vista {
			return true, 0
		}
	}

	if len(reg.instantes) >= l.max {
		espera := reg.instantes[0].Add(l.janela).Sub(agora)
		if espera < time.Second {
			espera = time.Second
		}
		return false, espera
	}

	reg.instantes = append(reg.instantes, agora)
	if chaveIdemp != "" {
		reg.chaves[chaveIdemp] = agora
	}
	return true, 0
}

func extrairOrigemCliente(r *http.Request) string {
	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		partes := strings.Split(xff, ",")
		if len(partes) > 0 && strings.TrimSpace(partes[0]) != "" {
			return strings.TrimSpace(partes[0])
		}
	}
	host, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr))
	if err == nil && host != "" {
		return host
	}
	if r.RemoteAddr != "" {
		return r.RemoteAddr
	}
	return "desconhecido"
}
