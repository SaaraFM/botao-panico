// Package discovery implementa o registro e descoberta de serviços (Service Discovery)
// com verificação ativa de saúde via /healthz (Semana 16 CIT7219).
package discovery

import (
	"sort"
	"sync"
	"time"
)

// Instancia representa uma réplica registrada de um microsserviço.
type Instancia struct {
	Service string `json:"service"`
	Addr    string `json:"addr"`
}

// SnapshotInstancia expõe o estado de uma instância para inspeção (somente leitura).
type SnapshotInstancia struct {
	Service      string    `json:"service"`
	Addr         string    `json:"addr"`
	Healthy      bool      `json:"healthy"`
	LastCheck    time.Time `json:"last_check,omitempty"`
	RegisteredAt time.Time `json:"registered_at"`
}

type registroInterno struct {
	addr         string
	healthy      bool
	lastCheck    time.Time
	registeredAt time.Time
}

// Registro mantém em memória o catálogo de instâncias e seus estados de saúde.
type Registro struct {
	mu    sync.RWMutex
	dados map[string]map[string]*registroInterno
}

// NovoRegistro cria um catálogo vazio de descoberta de serviços.
func NovoRegistro() *Registro {
	return &Registro{
		dados: make(map[string]map[string]*registroInterno),
	}
}

// Register registra ou renova uma instância, marcando-a inicialmente como saudável.
func (r *Registro) Register(inst Instancia) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.dados[inst.Service] == nil {
		r.dados[inst.Service] = make(map[string]*registroInterno)
	}
	r.dados[inst.Service][inst.Addr] = &registroInterno{
		addr:         inst.Addr,
		healthy:      true,
		registeredAt: time.Now(),
	}
}

// Deregister remove uma instância do catálogo (ex.: durante graceful shutdown).
func (r *Registro) Deregister(inst Instancia) {
	r.mu.Lock()
	defer r.mu.Unlock()

	insts, ok := r.dados[inst.Service]
	if !ok {
		return
	}
	delete(insts, inst.Addr)
	if len(insts) == 0 {
		delete(r.dados, inst.Service)
	}
}

// Instances retorna os endereços das instâncias saudáveis de um serviço, ordenados.
func (r *Registro) Instances(service string) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	insts := r.dados[service]
	var saudaveis []string
	for addr, rec := range insts {
		if rec.healthy {
			saudaveis = append(saudaveis, addr)
		}
	}
	sort.Strings(saudaveis)
	return saudaveis
}

// All retorna um snapshot de todas as instâncias cadastradas (saudáveis ou não).
func (r *Registro) All() []SnapshotInstancia {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var out []SnapshotInstancia
	for svc, insts := range r.dados {
		for _, rec := range insts {
			out = append(out, SnapshotInstancia{
				Service:      svc,
				Addr:         rec.addr,
				Healthy:      rec.healthy,
				LastCheck:    rec.lastCheck,
				RegisteredAt: rec.registeredAt,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Service != out[j].Service {
			return out[i].Service < out[j].Service
		}
		return out[i].Addr < out[j].Addr
	})
	return out
}

// Services retorna a lista ordenada dos nomes de serviços com alguma instância cadastrada.
func (r *Registro) Services() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	out := make([]string, 0, len(r.dados))
	for svc := range r.dados {
		out = append(out, svc)
	}
	sort.Strings(out)
	return out
}

// SetHealthy atualiza o estado de saúde de uma instância após checagem ativa.
func (r *Registro) SetHealthy(service, addr string, healthy bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if insts, ok := r.dados[service]; ok {
		if rec, ok := insts[addr]; ok {
			rec.healthy = healthy
			rec.lastCheck = time.Now()
		}
	}
}

// IsHealthy informa o estado atual de saúde de uma instância específica.
func (r *Registro) IsHealthy(service, addr string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if insts, ok := r.dados[service]; ok {
		if rec, ok := insts[addr]; ok {
			return rec.healthy
		}
	}
	return false
}
