package discovery

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Cliente comunica com o Service Registry para registrar instâncias e consultar endereços saudáveis.
type Cliente struct {
	URLBase   string
	ClienteHT *http.Client
}

// NovoCliente instancia um cliente HTTP para o Service Registry.
func NovoCliente(urlBase string) *Cliente {
	return &Cliente{
		URLBase:   strings.TrimRight(strings.TrimSpace(urlBase), "/"),
		ClienteHT: &http.Client{Timeout: 3 * time.Second},
	}
}

// Registrar anuncia uma instância ativa no Service Registry.
func (c *Cliente) Registrar(ctx context.Context, inst Instancia) error {
	return c.enviar(ctx, "/register", inst)
}

// Remover retira uma instância do Service Registry no encerramento.
func (c *Cliente) Remover(ctx context.Context, inst Instancia) error {
	return c.enviar(ctx, "/deregister", inst)
}

func (c *Cliente) enviar(ctx context.Context, caminho string, inst Instancia) error {
	corpo, err := json.Marshal(inst)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URLBase+caminho, bytes.NewReader(corpo))
	if err != nil {
		return fmt.Errorf("discovery: requisição inválida: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.ClienteHT.Do(req)
	if err != nil {
		return fmt.Errorf("discovery: falha ao contatar registry em %s: %w", c.URLBase, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("discovery: registry recusou %s (status %d): %s", caminho, resp.StatusCode, string(b))
	}
	return nil
}

// Buscar consulta as instâncias saudáveis disponíveis para um serviço.
func (c *Cliente) Buscar(ctx context.Context, service string) ([]string, error) {
	u := c.URLBase + "/instances?service=" + url.QueryEscape(service)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, fmt.Errorf("discovery: requisição inválida: %w", err)
	}

	resp, err := c.ClienteHT.Do(req)
	if err != nil {
		return nil, fmt.Errorf("discovery: falha ao consultar registry: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("discovery: registry devolveu status %d: %s", resp.StatusCode, string(b))
	}

	var out respostaInstancias
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out); err != nil {
		return nil, fmt.Errorf("discovery: resposta inválida do registry: %w", err)
	}
	return out.Instances, nil
}
