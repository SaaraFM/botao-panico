package discovery

import (
	"encoding/json"
	"net/http"
	"strings"
)

type respostaInstancias struct {
	Service   string   `json:"service"`
	Instances []string `json:"instances"`
}

// Servidor expõe as rotas HTTP do Service Registry.
type Servidor struct {
	registro *Registro
}

// NovoServidor cria o servidor HTTP do Service Registry.
func NovoServidor(registro *Registro) *Servidor {
	return &Servidor{registro: registro}
}

// Rotas retorna o http.Handler com os endpoints do Service Registry.
func (s *Servidor) Rotas() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /register", s.handleRegister)
	mux.HandleFunc("POST /deregister", s.handleDeregister)
	mux.HandleFunc("GET /instances", s.handleInstances)
	mux.HandleFunc("GET /services", s.handleServices)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	return mux
}

func (s *Servidor) handleRegister(w http.ResponseWriter, r *http.Request) {
	inst, ok := decodificarInstancia(w, r)
	if !ok {
		return
	}
	s.registro.Register(inst)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Servidor) handleDeregister(w http.ResponseWriter, r *http.Request) {
	inst, ok := decodificarInstancia(w, r)
	if !ok {
		return
	}
	s.registro.Deregister(inst)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Servidor) handleInstances(w http.ResponseWriter, r *http.Request) {
	svc := strings.TrimSpace(r.URL.Query().Get("service"))
	if svc == "" {
		http.Error(w, `{"erro":"parâmetro service é obrigatório"}`, http.StatusBadRequest)
		return
	}
	insts := s.registro.Instances(svc)
	if insts == nil {
		insts = []string{}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(respostaInstancias{
		Service:   svc,
		Instances: insts,
	})
}

func (s *Servidor) handleServices(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"services":  s.registro.Services(),
		"instances": s.registro.All(),
	})
}

func decodificarInstancia(w http.ResponseWriter, r *http.Request) (Instancia, bool) {
	var inst Instancia
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&inst); err != nil {
		http.Error(w, `{"erro":"JSON inválido"}`, http.StatusBadRequest)
		return Instancia{}, false
	}
	inst.Service = strings.TrimSpace(inst.Service)
	inst.Addr = strings.TrimRight(strings.TrimSpace(inst.Addr), "/")
	if inst.Service == "" || inst.Addr == "" {
		http.Error(w, `{"erro":"service e addr são obrigatórios"}`, http.StatusBadRequest)
		return Instancia{}, false
	}
	return inst, true
}
