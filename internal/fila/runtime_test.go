package fila

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/plataforma-mulher/botao-panico/internal/alerta"
	"github.com/plataforma-mulher/botao-panico/internal/armazenamento"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

func TestRuntimeRabbitMQReconectaPublisherEConsumidores(t *testing.T) {
	amqpURL := "amqp://guest:guest@127.0.0.1:5672/"
	conn, err := amqp.Dial(amqpURL)
	if err != nil {
		t.Skip("RabbitMQ local indisponível para o teste de reconexão")
	}
	_ = conn.Close()

	sufixo := fmt.Sprintf("%d", time.Now().UnixNano())
	exchange := "test.runtime." + sufixo
	exchangeDLX := exchange + ".dlx"
	filaNotif := exchange + ".notifications"
	filaAudit := exchange + ".audit"
	filaDLQ := exchange + ".dlq"

	repo := armazenamento.NovaMemoria()
	servico := alerta.NovoServico(repo, nil, nil, time.Second)
	runtime := NovoRuntimeRabbitMQ(OpcoesRuntimeRabbitMQ{
		RabbitMQ: OpcoesRabbitMQ{
			URL: amqpURL, ExchangeEventos: exchange, ExchangeDLX: exchangeDLX,
			FilaNotificacoes: filaNotif, RoutingKeyNotificacoes: "alerta.criado",
			FilaAuditoria: filaAudit, RoutingKeyAuditoria: "#", FilaDLQ: filaDLQ,
		},
		Servico: servico, Repositorio: repo,
		FilaNotificacoes: filaNotif, FilaAuditoria: filaAudit,
		RoutingKeyNotificacoes: "alerta.criado",
	})
	ctx, cancelar := context.WithCancel(context.Background())
	require.NoError(t, runtime.Iniciar(ctx, 3, 20*time.Millisecond))
	t.Cleanup(func() {
		cancelar()
		runtime.Parar()
		limparTopologiaTeste(t, amqpURL, []string{filaNotif, filaAudit, filaDLQ}, []string{exchange, exchangeDLX})
	})

	runtime.mu.RLock()
	conexaoAntiga := runtime.gerenciador.Conexao()
	runtime.mu.RUnlock()
	require.NoError(t, conexaoAntiga.Close())

	require.Eventually(t, func() bool {
		runtime.mu.RLock()
		gerenciador := runtime.gerenciador
		runtime.mu.RUnlock()
		return gerenciador != nil && gerenciador.Conexao() != conexaoAntiga && !gerenciador.Conexao().IsClosed()
	}, 8*time.Second, 50*time.Millisecond, "o supervisor deve criar uma nova conexão e reativar os workers")

	runtime.mu.RLock()
	gerenciador := runtime.gerenciador
	runtime.mu.RUnlock()
	require.NoError(t, gerenciador.Publicar(context.Background(), "test.reconnected", alerta.Envelope{
		Evento: "test.reconnected", Versao: 1, IDEvento: "evt-runtime-reconnect",
		EmitidoEm: time.Now().UTC(),
	}))
	require.Eventually(t, func() bool {
		registros, err := repo.ListarAuditoria(context.Background(), 10)
		return err == nil && len(registros) == 1
	}, 5*time.Second, 50*time.Millisecond, "o consumidor de auditoria deve receber mensagens após a reconexão")
}

func limparTopologiaTeste(t *testing.T, url string, filas, exchanges []string) {
	t.Helper()
	conn, err := amqp.Dial(url)
	if err != nil {
		return
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return
	}
	defer ch.Close()
	for _, nome := range filas {
		_, _ = ch.QueueDelete(nome, false, false, false)
	}
	for _, nome := range exchanges {
		_ = ch.ExchangeDelete(nome, false, false)
	}
}
