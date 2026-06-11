// Package broker interliga instâncias do StreamPulse via Redis Pub/Sub.
//
// O Hub é local a cada instância. Com N réplicas atrás de um load balancer,
// um evento publicado via gRPC na instância A precisa alcançar clientes
// WebSocket conectados nas instâncias B e C. O broker publica cada evento em
// um canal Redis e reentrega localmente o que chega das outras instâncias,
// ignorando as próprias mensagens pelo campo src.
package broker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/redis/go-redis/v9"

	"github.com/LercZin/streampulse/internal/hub"
)

const channel = "streampulse.events"

type wire struct {
	Src   string          `json:"src"`
	Topic string          `json:"topic"`
	Frame json.RawMessage `json:"frame"`
}

// Broker publica e consome eventos no Redis.
type Broker struct {
	rdb        *redis.Client
	hub        *hub.Hub
	log        *slog.Logger
	instanceID string
}

// New conecta ao Redis e valida a conexão com um PING.
func New(ctx context.Context, addr string, h *hub.Hub, log *slog.Logger) (*Broker, error) {
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	if err := rdb.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("redis ping: %w", err)
	}

	id := make([]byte, 8)
	if _, err := rand.Read(id); err != nil {
		return nil, fmt.Errorf("gerar instance id: %w", err)
	}

	return &Broker{
		rdb:        rdb,
		hub:        h,
		log:        log,
		instanceID: hex.EncodeToString(id),
	}, nil
}

// Publish envia o frame de um tópico para as demais instâncias.
func (b *Broker) Publish(ctx context.Context, topic string, frame []byte) error {
	payload, err := json.Marshal(wire{Src: b.instanceID, Topic: topic, Frame: frame})
	if err != nil {
		return err
	}
	return b.rdb.Publish(ctx, channel, payload).Err()
}

// Run consome o canal Redis até o contexto ser cancelado, reentregando no Hub
// local os eventos publicados por outras instâncias. O client do go-redis
// reconecta a assinatura automaticamente em caso de queda.
func (b *Broker) Run(ctx context.Context) {
	sub := b.rdb.Subscribe(ctx, channel)
	defer sub.Close()

	ch := sub.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			var w wire
			if err := json.Unmarshal([]byte(msg.Payload), &w); err != nil {
				b.log.Warn("mensagem inválida no canal redis", "err", err)
				continue
			}
			if w.Src == b.instanceID {
				continue // já entregue localmente na ingestão
			}
			b.hub.Broadcast(w.Topic, []byte(w.Frame))
		}
	}
}

// Close encerra a conexão com o Redis.
func (b *Broker) Close() error { return b.rdb.Close() }
