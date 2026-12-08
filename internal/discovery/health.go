package discovery

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"time"
)

// VerificadorSaude consulta periodicamente GET /healthz de cada instância registrada.
type VerificadorSaude struct {
	Registro  *Registro
	Intervalo time.Duration
	ClienteHT *http.Client
	Caminho   string
}

// NovoVerificadorSaude cria um verificador periódico de saúde para o Registro.
func NovoVerificadorSaude(reg *Registro, intervalo time.Duration) *VerificadorSaude {
	if intervalo <= 0 {
		intervalo = 5 * time.Second
	}
	return &VerificadorSaude{
		Registro:  reg,
		Intervalo: intervalo,
		ClienteHT: &http.Client{Timeout: 2 * time.Second},
		Caminho:   "/healthz",
	}
}

// Iniciar executa o laço de verificação periódica até que o contexto seja cancelado.
func (v *VerificadorSaude) Iniciar(ctx context.Context) {
	ticker := time.NewTicker(v.Intervalo)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			v.VerificarTodas(ctx)
		}
	}
}

// VerificarTodas verifica imediatamente todas as instâncias cadastradas no registro.
func (v *VerificadorSaude) VerificarTodas(ctx context.Context) {
	caminho := v.Caminho
	if caminho == "" {
		caminho = "/healthz"
	}
	for _, inst := range v.Registro.All() {
		saudavel := v.checarUma(ctx, inst.Addr+caminho)
		if saudavel != inst.Healthy {
			slog.Info("discovery: mudança de saúde da instância",
				"servico", inst.Service,
				"endereco", inst.Addr,
				"saudavel", saudavel,
			)
		}
		v.Registro.SetHealthy(inst.Service, inst.Addr, saudavel)
	}
}

func (v *VerificadorSaude) checarUma(ctx context.Context, url string) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}
	resp, err := v.ClienteHT.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}
