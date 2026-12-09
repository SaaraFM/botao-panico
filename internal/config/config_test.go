package config_test

import (
	"testing"
	"time"

	"github.com/plataforma-mulher/botao-panico/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func fonte(vars map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := vars[k]
		return v, ok
	}
}

func TestCarregar_Padroes(t *testing.T) {
	cfg, err := config.CarregarDe(fonte(map[string]string{
		"PANIC_SERVICE_KEY": "segredo-super-seguro-com-mais-de-32-caracteres",
	}))
	require.NoError(t, err)
	assert.Equal(t, "8080", cfg.Porta)
	assert.Equal(t, "50051", cfg.PortaGRPC)
	assert.Equal(t, "127.0.0.1", cfg.HostGRPC)
	assert.Equal(t, "127.0.0.1:50051", cfg.EnderecoGRPC())
	assert.Equal(t, config.URLBancoPadrao, cfg.URLBanco)
	assert.Equal(t, config.URLAPIExternaPadrao, cfg.URLAPIExterna)
	assert.Equal(t, 3*time.Second, cfg.TimeoutAPIExterna)
	assert.Equal(t, 5*time.Second, cfg.TimeoutNotificacoes)
	assert.True(t, cfg.GeocodificacaoAtiva())
	assert.True(t, cfg.AutenticacaoAtiva())
	assert.NotEmpty(t, cfg.ChaveServico)
	assert.True(t, cfg.ExigirAutenticacao)
	assert.True(t, cfg.FilasAtivas)
	assert.Equal(t, "amqp://guest:guest@127.0.0.1:5672/", cfg.AMQPURL)
	assert.Equal(t, "panico.eventos", cfg.ExchangeEventos)
	assert.Equal(t, "panico.eventos.dlx", cfg.ExchangeDLX)
	assert.Equal(t, "panico.alertas.notificacoes", cfg.FilaNotificacoes)
	assert.Equal(t, "alerta.criado", cfg.RoutingKeyNotificacoes)
	assert.Equal(t, "panico.alertas.auditoria", cfg.FilaAuditoria)
	assert.Equal(t, "#", cfg.RoutingKeyAuditoria)
	assert.Equal(t, "panico.alertas.dlq", cfg.FilaDLQ)
	assert.Equal(t, 5*time.Second, cfg.TimeoutWorker)
	assert.False(t, cfg.EmailDemoAtivo)

	// Defaults de resiliência e rate limiting
	assert.Equal(t, 3, cfg.CircuitBreakerMaxFalhas)
	assert.Equal(t, 10*time.Second, cfg.CircuitBreakerTimeoutRecuperacao)
	assert.Equal(t, 1*time.Second, cfg.NominatimIntervaloMinimo)
	assert.True(t, cfg.MetricasAtivas)
	assert.True(t, cfg.MetricasAcessoLocalIrrestrito)
}

func TestCarregar_Personalizado(t *testing.T) {
	cfg, err := config.CarregarDe(fonte(map[string]string{
		"PORT": "9000", "GRPC_PORT": "9001", "GRPC_HOST": "127.0.0.1",
		"DATABASE_URL": "file:/tmp/x.db", "EXTERNAL_API_URL": "",
		"EXTERNAL_API_TIMEOUT": "750ms", "NOTIFICATION_TIMEOUT": "2s",
		"SERVICE_KEY":                         "segredo-super-seguro-com-mais-de-16-chars",
		"FILAS_ATIVAS":                        "false",
		"CIRCUIT_BREAKER_MAX_FALHAS":          "5",
		"CIRCUIT_BREAKER_TIMEOUT_RECUPERACAO": "20s",
		"NOMINATIM_INTERVALO_MINIMO":          "500ms",
		"METRICAS_ATIVAS":                     "false",
		"METRICAS_ACESSO_LOCAL_IRRESTRITO":    "false",
	}))
	require.NoError(t, err)
	assert.False(t, cfg.FilasAtivas)
	assert.Equal(t, "9000", cfg.Porta)
	assert.Equal(t, "9001", cfg.PortaGRPC)
	assert.Equal(t, "127.0.0.1:9001", cfg.EnderecoGRPC())
	assert.Equal(t, "file:/tmp/x.db", cfg.URLBanco)
	assert.False(t, cfg.GeocodificacaoAtiva(), "URL vazia desativa a geocodificação")
	assert.Equal(t, 750*time.Millisecond, cfg.TimeoutAPIExterna)
	assert.Equal(t, 2*time.Second, cfg.TimeoutNotificacoes)
	assert.True(t, cfg.AutenticacaoAtiva())
	assert.Equal(t, "segredo-super-seguro-com-mais-de-16-chars", cfg.ChaveServico)
	assert.Equal(t, 5, cfg.CircuitBreakerMaxFalhas)
	assert.Equal(t, 20*time.Second, cfg.CircuitBreakerTimeoutRecuperacao)
	assert.Equal(t, 500*time.Millisecond, cfg.NominatimIntervaloMinimo)
	assert.False(t, cfg.MetricasAtivas)
	assert.False(t, cfg.MetricasAcessoLocalIrrestrito)
}

func TestCarregar_ConflitoPortas(t *testing.T) {
	_, err := config.CarregarDe(fonte(map[string]string{
		"PORT":      "8080",
		"GRPC_PORT": "8080",
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "não podem usar a mesma porta")
}

func TestCarregar_SegurancaAutenticacao(t *testing.T) {
	_, err := config.CarregarDe(fonte(map[string]string{
		"EXIGIR_AUTENTICACAO": "true",
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "EXIGIR_AUTENTICACAO")

	_, err = config.CarregarDe(fonte(map[string]string{
		"SERVICE_KEY": "chave-curta",
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "PANIC_SERVICE_KEY insegura")
}

func TestCarregar_FilasMensageriaRabbitMQ(t *testing.T) {
	cfg, err := config.CarregarDe(fonte(map[string]string{
		"PANIC_SERVICE_KEY":                 "segredo-super-seguro-com-mais-de-32-caracteres",
		"FILAS_ATIVAS":                      "true",
		"AMQP_URL":                          "amqp://usuario:senha@10.0.0.2:5672/",
		"RABBITMQ_EXCHANGE":                 "custom.eventos",
		"RABBITMQ_DLX":                      "custom.dlx",
		"RABBITMQ_QUEUE_NOTIFICACOES":       "custom.fila.notificacoes",
		"RABBITMQ_ROUTING_KEY_NOTIFICACOES": "evento.emergencia",
		"RABBITMQ_QUEUE_AUDITORIA":          "custom.fila.auditoria",
		"RABBITMQ_ROUTING_KEY_AUDITORIA":    "evento.*",
		"RABBITMQ_QUEUE_DLQ":                "custom.fila.dlq",
		"WORKER_SHUTDOWN_TIMEOUT":           "8s",
	}))
	require.NoError(t, err)
	assert.True(t, cfg.FilasAtivas)
	assert.Equal(t, "amqp://usuario:senha@10.0.0.2:5672/", cfg.AMQPURL)
	assert.Equal(t, "custom.eventos", cfg.ExchangeEventos)
	assert.Equal(t, "custom.dlx", cfg.ExchangeDLX)
	assert.Equal(t, "custom.fila.notificacoes", cfg.FilaNotificacoes)
	assert.Equal(t, "evento.emergencia", cfg.RoutingKeyNotificacoes)
	assert.Equal(t, "custom.fila.auditoria", cfg.FilaAuditoria)
	assert.Equal(t, "evento.*", cfg.RoutingKeyAuditoria)
	assert.Equal(t, "custom.fila.dlq", cfg.FilaDLQ)
	assert.Equal(t, 8*time.Second, cfg.TimeoutWorker)
}

func TestCarregar_EmailDemoValidacao(t *testing.T) {
	// Se EMAIL_DEMO_ATIVO for true mas SMTP não for informado, deve falhar
	_, err := config.CarregarDe(fonte(map[string]string{
		"EMAIL_DEMO_ATIVO": "true",
		"SMTP_HOST":        "",
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "SMTP_HOST")

	// Com SMTP configurado corretamente
	cfg, err := config.CarregarDe(fonte(map[string]string{
		"PANIC_SERVICE_KEY": "segredo-super-seguro-com-mais-de-32-caracteres",
		"EMAIL_DEMO_ATIVO":  "true",
		"SMTP_HOST":         "smtp.gmail.com",
		"SMTP_FROM":         "teste@demo.local",
	}))
	require.NoError(t, err)
	assert.True(t, cfg.EmailDemoAtivo)
	assert.Equal(t, "smtp.gmail.com", cfg.SMTPHost)
	assert.Equal(t, "teste@demo.local", cfg.SMTPRemetente)
	assert.True(t, cfg.SMTPExigirTLS)
	assert.Equal(t, 5, cfg.EmailDemoMaxPorHora)
	assert.Equal(t, 10*time.Second, cfg.EmailDemoTimeout)
	assert.True(t, cfg.DestinatarioAutorizado("plataformadamulheroficial@gmail.com"))
	assert.False(t, cfg.DestinatarioAutorizado("hacker@malicioso.com"))

	// Configuração personalizada de destinatários e rate limit
	cfgCustom, err := config.CarregarDe(fonte(map[string]string{
		"PANIC_SERVICE_KEY":               "segredo-super-seguro-com-mais-de-32-caracteres",
		"EMAIL_DEMO_ATIVO":                "true",
		"SMTP_HOST":                       "smtp.provedor.com",
		"SMTP_FROM":                       "alerta@provedor.com",
		"EMAIL_DESTINATARIOS_AUTORIZADOS": "prof.teste@ufsc.br, orientadora@ufsc.br",
		"EMAIL_DEMO_MAX_POR_HORA":         "3",
		"EMAIL_DEMO_TIMEOUT":              "15s",
		"SMTP_EXIGIR_TLS":                 "true",
	}))
	require.NoError(t, err)
	assert.True(t, cfgCustom.DestinatarioAutorizado("prof.teste@ufsc.br"))
	assert.True(t, cfgCustom.DestinatarioAutorizado("orientadora@ufsc.br"))
	assert.False(t, cfgCustom.DestinatarioAutorizado("outro@externo.com"))
	assert.Equal(t, 3, cfgCustom.EmailDemoMaxPorHora)
	assert.Equal(t, 15*time.Second, cfgCustom.EmailDemoTimeout)

	// Falha com remetente inválido (sem @)
	_, err = config.CarregarDe(fonte(map[string]string{
		"EMAIL_DEMO_ATIVO": "true",
		"SMTP_HOST":        "smtp.gmail.com",
		"SMTP_FROM":        "remetente_invalido",
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "SMTP_FROM")

	// Falha com destinatário autorizado inválido
	_, err = config.CarregarDe(fonte(map[string]string{
		"EMAIL_DEMO_ATIVO":                "true",
		"SMTP_HOST":                       "smtp.gmail.com",
		"SMTP_FROM":                       "alerta@demo.com",
		"EMAIL_DESTINATARIOS_AUTORIZADOS": "destinatario_sem_arroba",
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "EMAIL_DESTINATARIOS_AUTORIZADOS")
}

func TestCarregar_CircuitBreakerInvalido(t *testing.T) {
	_, err := config.CarregarDe(fonte(map[string]string{
		"CIRCUIT_BREAKER_MAX_FALHAS": "invalido",
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "CIRCUIT_BREAKER_MAX_FALHAS")

	_, err = config.CarregarDe(fonte(map[string]string{
		"CIRCUIT_BREAKER_TIMEOUT_RECUPERACAO": "tempo_errado",
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "CIRCUIT_BREAKER_TIMEOUT_RECUPERACAO")

	_, err = config.CarregarDe(fonte(map[string]string{
		"NOMINATIM_INTERVALO_MINIMO": "tempo_errado",
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "NOMINATIM_INTERVALO_MINIMO")
}

func TestCarregar_ServiceDiscoveryOpcional(t *testing.T) {
	cfgPadrao, err := config.CarregarDe(fonte(map[string]string{
		"EXIGIR_AUTENTICACAO": "false",
	}))
	require.NoError(t, err)
	assert.False(t, cfgPadrao.DiscoveryAtivo())
	assert.Equal(t, "http://localhost:8080", cfgPadrao.EnderecoProprio())

	cfgAtivo, err := config.CarregarDe(fonte(map[string]string{
		"EXIGIR_AUTENTICACAO": "false",
		"PORT":                "8081",
		"REGISTRY_URL":        "http://127.0.0.1:9500/",
		"SERVICE_ADDR":        "http://127.0.0.1:8081/",
	}))
	require.NoError(t, err)
	assert.True(t, cfgAtivo.DiscoveryAtivo())
	assert.Equal(t, "http://127.0.0.1:9500", cfgAtivo.RegistryURL)
	assert.Equal(t, "http://127.0.0.1:8081", cfgAtivo.EnderecoProprio())

	_, err = config.CarregarDe(fonte(map[string]string{
		"EXIGIR_AUTENTICACAO": "false",
		"REGISTRY_URL":        "endereco-invalido",
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "REGISTRY_URL")
}

func TestCarregar_JWTOpcionalERetrocompativel(t *testing.T) {
	cfgJWT, err := config.CarregarDe(fonte(map[string]string{
		"EXIGIR_AUTENTICACAO": "true",
		"JWT_SECRET":          "segredo-jwt-seguro-minimo-16-chars",
		"JWT_ISSUER":          "plataforma-mulher",
		"JWT_SUBJECTS":        "edge-panic-alert,servico-auditoria",
	}))
	require.NoError(t, err)
	assert.True(t, cfgJWT.AutenticacaoAtiva())
	assert.Equal(t, "segredo-jwt-seguro-minimo-16-chars", cfgJWT.JWTSegredo)
	assert.Equal(t, "plataforma-mulher", cfgJWT.JWTIssuer)

	_, err = config.CarregarDe(fonte(map[string]string{
		"EXIGIR_AUTENTICACAO": "false",
		"JWT_SECRET":          "curto",
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "JWT_SECRET")
}

func TestCarregar_JWTExigeIssuerESujeitosAutorizados(t *testing.T) {
	base := map[string]string{
		"EXIGIR_AUTENTICACAO": "true",
		"JWT_SECRET":          "segredo-jwt-seguro-minimo-16-chars",
	}

	_, err := config.CarregarDe(fonte(base))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "JWT_ISSUER")
	assert.Contains(t, err.Error(), "JWT_SUBJECTS")

	base["JWT_ISSUER"] = "plataforma-mulher"
	_, err = config.CarregarDe(fonte(base))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "JWT_SUBJECTS")
}
