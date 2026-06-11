//go:build integration

package broker

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/LercZin/streampulse/internal/hub"
)

// TestFanOutEntreInstancias simula o cenário de escala horizontal: duas
// "instâncias" (dois Hubs com seus brokers) interligadas por um Redis real.
// Um evento publicado na instância A deve chegar ao cliente da instância B —
// e a instância A não pode reentregar a própria mensagem (dedup por src).
//
// Requer um Redis acessível (default localhost:6379, sobrescreva com
// REDIS_TEST_ADDR). Em CI/local: docker compose up -d redis && make integration.
func TestFanOutEntreInstancias(t *testing.T) {
	addr := os.Getenv("REDIS_TEST_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))

	newInstance := func() (*hub.Hub, *Broker) {
		h := hub.New(hub.Options{})
		go h.Run(ctx)
		b, err := New(ctx, addr, h, log)
		if err != nil {
			t.Skipf("redis indisponível em %s: %v", addr, err)
		}
		go b.Run(ctx)
		return h, b
	}

	hubA, brokerA := newInstance()
	hubB, _ := newInstance()

	clientA := hubA.NewClient([]string{"pedidos.42"})
	hubA.Register(clientA)
	clientB := hubB.NewClient([]string{"pedidos.42"})
	hubB.Register(clientB)

	// A assinatura do Pub/Sub é assíncrona; dá um tempo para estabelecer.
	time.Sleep(300 * time.Millisecond)

	frame := []byte(`{"topic":"pedidos.42","payload":{"ok":true}}`)

	// Caminho real da ingestão: entrega local + propagação via Redis.
	hubA.Broadcast("pedidos.42", frame)
	if err := brokerA.Publish(ctx, "pedidos.42", frame); err != nil {
		t.Fatalf("publish: %v", err)
	}

	// Cliente da instância B recebe via Redis.
	select {
	case got := <-clientB.Send:
		if string(got) != string(frame) {
			t.Fatalf("frame na instância B: %s", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout: evento não cruzou as instâncias via Redis")
	}

	// Cliente da instância A recebe UMA vez (local), sem eco do Redis.
	select {
	case <-clientA.Send:
	case <-time.After(2 * time.Second):
		t.Fatal("cliente local não recebeu a entrega direta")
	}
	select {
	case dup := <-clientA.Send:
		t.Fatalf("eco indevido via Redis na própria instância: %s", dup)
	case <-time.After(500 * time.Millisecond):
		// esperado: nada
	}
}
