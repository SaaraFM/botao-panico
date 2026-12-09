package fila

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/plataforma-mulher/botao-panico/internal/alerta"
	"github.com/plataforma-mulher/botao-panico/internal/notificacao"
	"github.com/plataforma-mulher/botao-panico/internal/observabilidade"
	amqp "github.com/rabbitmq/amqp091-go"
)

// OpcoesRuntimeRabbitMQ contém dependências estáveis usadas em cada ciclo de conexão.
type OpcoesRuntimeRabbitMQ struct {
	RabbitMQ               OpcoesRabbitMQ
	Servico                *alerta.Servico
	Repositorio            alerta.RepositorioOutbox
	EmailDemo              *notificacao.EmailDemoNotificador
	Metricas               *observabilidade.Metricas
	FilaAuditoria          string
	FilaNotificacoes       string
	RoutingKeyNotificacoes string
}

// RuntimeRabbitMQ supervisiona publisher, relay e consumidores e recria todo o conjunto
// quando a conexão AMQP cai. A outbox durável mantém tarefas aguardando a recuperação.
type RuntimeRabbitMQ struct {
	opcoes       OpcoesRuntimeRabbitMQ
	mu           sync.RWMutex
	ctx          context.Context
	cancel       context.CancelFunc
	gerenciador  *GerenciadorRabbitMQ
	relay        *OutboxRelay
	notificacoes *ConsumidorNotificacoes
	auditoria    *ConsumidorAuditoria
	fechamento   <-chan *amqp.Error
	despertar    chan struct{}
	wg           sync.WaitGroup
	iniciado     bool
}

func NovoRuntimeRabbitMQ(opts OpcoesRuntimeRabbitMQ) *RuntimeRabbitMQ {
	return &RuntimeRabbitMQ{opcoes: opts, despertar: make(chan struct{}, 1)}
}

// Iniciar aguarda o broker na inicialização. Depois da conexão inicial, a reconexão
// passa a ser supervisionada em segundo plano sem encerrar a API.
func (r *RuntimeRabbitMQ) Iniciar(ctx context.Context, tentativas int, intervalo time.Duration) error {
	r.mu.Lock()
	if r.iniciado {
		r.mu.Unlock()
		return nil
	}
	r.ctx, r.cancel = context.WithCancel(ctx)
	r.mu.Unlock()

	r.opcoes.Servico.AtivarModoAssincrono(func() {
		select {
		case r.despertar <- struct{}{}:
		default:
		}
	})

	if err := r.conectarAteDisponivel(tentativas, intervalo); err != nil {
		r.cancel()
		return err
	}
	r.mu.Lock()
	r.iniciado = true
	r.wg.Add(1)
	r.mu.Unlock()
	go r.supervisionar()
	return nil
}

func (r *RuntimeRabbitMQ) conectarAteDisponivel(limite int, intervalo time.Duration) error {
	if intervalo <= 0 {
		intervalo = 2 * time.Second
	}
	var ultimoErro error
	for tentativa := 1; limite == 0 || tentativa <= limite; tentativa++ {
		if err := r.conectarUmaVez(); err == nil {
			if tentativa > 1 {
				slog.Info("rabbitmq reconectado; relay e consumidores ativos", "tentativa", tentativa)
			}
			return nil
		} else {
			ultimoErro = err
			slog.Warn("falha ao restaurar runtime rabbitmq; nova tentativa agendada", "tentativa", tentativa, "erro", err)
		}
		t := time.NewTimer(intervalo)
		select {
		case <-r.ctx.Done():
			t.Stop()
			return r.ctx.Err()
		case <-t.C:
		}
	}
	return ultimoErro
}

func (r *RuntimeRabbitMQ) conectarUmaVez() error {
	g, err := NovoGerenciadorRabbitMQ(r.opcoes.RabbitMQ)
	if err != nil {
		return err
	}
	consNotif, err := NovoConsumidorNotificacoes(g.Conexao(), r.opcoes.Servico, r.opcoes.Repositorio, OpcoesConsumidorNotificacoes{
		Fila: r.opcoes.FilaNotificacoes, EmailDemo: r.opcoes.EmailDemo, Metricas: r.opcoes.Metricas,
	})
	if err != nil {
		_ = g.Fechar()
		return err
	}
	consAudit, err := NovoConsumidorAuditoria(g.Conexao(), r.opcoes.Servico, OpcoesConsumidorAuditoria{
		Fila: r.opcoes.FilaAuditoria, Metricas: r.opcoes.Metricas,
	})
	if err != nil {
		consNotif.Parar(r.opcoesShutdown())
		_ = g.Fechar()
		return err
	}
	if err := consNotif.Iniciar(); err != nil {
		consNotif.Parar(r.opcoesShutdown())
		consAudit.Parar(r.opcoesShutdown())
		_ = g.Fechar()
		return err
	}
	if err := consAudit.Iniciar(); err != nil {
		consNotif.Parar(r.opcoesShutdown())
		consAudit.Parar(r.opcoesShutdown())
		_ = g.Fechar()
		return err
	}

	relay := NovoOutboxRelay(r.opcoes.Repositorio, g, r.opcoes.RoutingKeyNotificacoes, 200*time.Millisecond)
	if r.opcoes.Metricas != nil {
		relay.ConectarMetricas(r.opcoes.Metricas)
	}
	relay.Iniciar()
	fechamento := g.Conexao().NotifyClose(make(chan *amqp.Error, 1))

	r.mu.Lock()
	r.gerenciador, r.relay = g, relay
	r.notificacoes, r.auditoria = consNotif, consAudit
	r.fechamento = fechamento
	r.mu.Unlock()
	return nil
}

func (r *RuntimeRabbitMQ) opcoesShutdown() time.Duration { return 5 * time.Second }

func (r *RuntimeRabbitMQ) supervisionar() {
	defer r.wg.Done()
	for {
		r.mu.RLock()
		fechamento, relay := r.fechamento, r.relay
		r.mu.RUnlock()
		select {
		case <-r.ctx.Done():
			r.desconectar()
			return
		case <-r.despertar:
			if relay != nil {
				relay.NotificarNovoAlerta()
			}
		case erro, aberto := <-fechamento:
			if r.ctx.Err() != nil {
				r.desconectar()
				return
			}
			if aberto && erro != nil {
				slog.Warn("conexão com rabbitmq perdida; outbox preservada e reconexão iniciada", "erro", erro)
			} else {
				slog.Warn("conexão com rabbitmq fechada; outbox preservada e reconexão iniciada")
			}
			r.desconectar()
			if err := r.conectarAteDisponivel(0, 2*time.Second); err != nil {
				return
			}
		}
	}
}

func (r *RuntimeRabbitMQ) desconectar() {
	r.mu.Lock()
	g, relay := r.gerenciador, r.relay
	consNotif, consAudit := r.notificacoes, r.auditoria
	r.gerenciador, r.relay, r.notificacoes, r.auditoria, r.fechamento = nil, nil, nil, nil, nil
	r.mu.Unlock()
	if relay != nil {
		relay.Parar()
	}
	if consNotif != nil {
		consNotif.Parar(r.opcoesShutdown())
	}
	if consAudit != nil {
		consAudit.Parar(r.opcoesShutdown())
	}
	if g != nil {
		_ = g.Fechar()
	}
}

// Saudavel informa se a conexão AMQP usada pelos workers permanece aberta.
func (r *RuntimeRabbitMQ) Saudavel() bool {
	r.mu.RLock()
	g := r.gerenciador
	r.mu.RUnlock()
	return g != nil && g.Conexao() != nil && !g.Conexao().IsClosed()
}

// Parar interrompe a supervisão e fecha os recursos da conexão atual.
func (r *RuntimeRabbitMQ) Parar() {
	r.mu.RLock()
	cancel, iniciado := r.cancel, r.iniciado
	r.mu.RUnlock()
	if cancel == nil {
		return
	}
	cancel()
	if iniciado {
		r.wg.Wait()
	} else {
		r.desconectar()
	}
	r.mu.Lock()
	r.iniciado = false
	r.mu.Unlock()
}
