// Package gateway implementa balanceamento de carga (Round-Robin e Least Connections)
// e API Gateway com Reverse Proxy sobre net/http/httputil (Semana 16 CIT7219).
package gateway

import (
	"errors"
	"sync"
)

// ErrSemInstancias indica que não há réplicas disponíveis para o serviço solicitado.
var ErrSemInstancias = errors.New("nenhuma instância saudável disponível")

// Balanceador escolhe uma instância de serviço entre as disponíveis.
type Balanceador interface {
	Escolher(servico string, instancias []string) (string, error)
}

// Liberador permite ao chamador avisar o balanceador quando uma requisição termina.
type Liberador interface {
	Liberar(servico, alvo string)
}

// RoundRobin distribui requisições circularmente entre as instâncias saudáveis.
type RoundRobin struct {
	mu      sync.Mutex
	indices map[string]int
}

// NovoRoundRobin cria um balanceador Round-Robin.
func NovoRoundRobin() *RoundRobin {
	return &RoundRobin{indices: make(map[string]int)}
}

// Escolher seleciona a próxima instância na rotação para o serviço.
func (r *RoundRobin) Escolher(servico string, instancias []string) (string, error) {
	if len(instancias) == 0 {
		return "", ErrSemInstancias
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	idx := r.indices[servico] % len(instancias)
	escolhida := instancias[idx]
	r.indices[servico] = (idx + 1) % len(instancias)
	return escolhida, nil
}

// MenosConexoes (Least Connections) escolhe a instância com menor quantidade de requisições ativas.
type MenosConexoes struct {
	mu     sync.Mutex
	ativas map[string]map[string]int
}

// NovoMenosConexoes cria um balanceador Least Connections.
func NovoMenosConexoes() *MenosConexoes {
	return &MenosConexoes{ativas: make(map[string]map[string]int)}
}

// Escolher retorna a instância com menos conexões em voo e incrementa seu contador.
func (m *MenosConexoes) Escolher(servico string, instancias []string) (string, error) {
	if len(instancias) == 0 {
		return "", ErrSemInstancias
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.ativas[servico] == nil {
		m.ativas[servico] = make(map[string]int)
	}
	contadores := m.ativas[servico]

	melhor := instancias[0]
	menor := contadores[melhor]
	for _, inst := range instancias[1:] {
		if c := contadores[inst]; c < menor {
			melhor = inst
			menor = c
		}
	}
	contadores[melhor] = menor + 1
	return melhor, nil
}

// Liberar decrementa o contador de conexões ativas da instância escolhida.
func (m *MenosConexoes) Liberar(servico, alvo string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if contadores := m.ativas[servico]; contadores != nil {
		if contadores[alvo] > 0 {
			contadores[alvo]--
		}
	}
}
