// Package config carrega a configuração do serviço a partir de variáveis de
// ambiente, com defaults pensados para desenvolvimento local.
package config

import (
	"fmt"
	"os"
	"strconv"

	"github.com/LercZin/streampulse/internal/hub"
)

// Config reúne toda a configuração do serviço.
type Config struct {
	GRPCAddr         string
	WSAddr           string
	RedisAddr        string // vazio = modo single-instance, sem Redis
	ClientBufferSize int
	OnBufferFull     hub.Policy
}

// Load lê as variáveis de ambiente e valida os valores.
func Load() (Config, error) {
	cfg := Config{
		GRPCAddr:         envOr("GRPC_ADDR", ":50051"),
		WSAddr:           envOr("WS_ADDR", ":8080"),
		RedisAddr:        os.Getenv("REDIS_ADDR"),
		ClientBufferSize: 256,
	}

	if raw := os.Getenv("CLIENT_BUFFER_SIZE"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			return cfg, fmt.Errorf("CLIENT_BUFFER_SIZE inválido: %q", raw)
		}
		cfg.ClientBufferSize = n
	}

	policy, ok := hub.ParsePolicy(os.Getenv("ON_BUFFER_FULL"))
	if !ok {
		return cfg, fmt.Errorf("ON_BUFFER_FULL inválido: %q (use drop_oldest ou close)", os.Getenv("ON_BUFFER_FULL"))
	}
	cfg.OnBufferFull = policy

	return cfg, nil
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
