package hub

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func startHub(t *testing.T, opts Options) *Hub {
	t.Helper()
	h := New(opts)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return h
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("timeout esperando condição")
}

func recvFrame(t *testing.T, c *Client) []byte {
	t.Helper()
	select {
	case frame, ok := <-c.Send:
		if !ok {
			t.Fatal("channel Send fechado inesperadamente")
		}
		return frame
	case <-time.After(2 * time.Second):
		t.Fatal("timeout esperando frame")
		return nil
	}
}

func TestBroadcastEntregaApenasParaAssinantes(t *testing.T) {
	h := startHub(t, Options{})

	a := h.NewClient([]string{"pedidos.42"})
	b := h.NewClient([]string{"cotacoes.PETR4"})
	h.Register(a)
	h.Register(b)
	waitFor(t, func() bool { return h.ActiveConnections() == 2 })

	h.Broadcast("pedidos.42", []byte("oi"))

	if got := string(recvFrame(t, a)); got != "oi" {
		t.Fatalf("frame errado: %q", got)
	}

	select {
	case frame := <-b.Send:
		t.Fatalf("cliente de outro tópico recebeu frame: %q", frame)
	case <-time.After(50 * time.Millisecond):
		// esperado: nada chega para b
	}
}

func TestDropOldestDescartaAsMaisAntigas(t *testing.T) {
	h := startHub(t, Options{ClientBufferSize: 2, OnBufferFull: DropOldest})

	c := h.NewClient([]string{"t"})
	h.Register(c)
	waitFor(t, func() bool { return h.ActiveConnections() == 1 })

	for i := 1; i <= 4; i++ {
		h.Broadcast("t", []byte(fmt.Sprintf("f%d", i)))
	}

	// f1 e f2 entram; f3 derruba f1; f4 derruba f2.
	waitFor(t, func() bool { return h.Dropped() == 2 })

	if got := string(recvFrame(t, c)); got != "f3" {
		t.Fatalf("esperava f3, recebi %q", got)
	}
	if got := string(recvFrame(t, c)); got != "f4" {
		t.Fatalf("esperava f4, recebi %q", got)
	}
	if h.Delivered() != 4 {
		t.Fatalf("delivered = %d, esperava 4", h.Delivered())
	}
}

func TestCloseClientEncerraClienteLento(t *testing.T) {
	h := startHub(t, Options{ClientBufferSize: 1, OnBufferFull: CloseClient})

	c := h.NewClient([]string{"t"})
	h.Register(c)
	waitFor(t, func() bool { return h.ActiveConnections() == 1 })

	h.Broadcast("t", []byte("f1")) // enche o buffer
	h.Broadcast("t", []byte("f2")) // estoura -> cliente removido

	waitFor(t, func() bool { return h.ClosedByBackpressure() == 1 })

	if got := string(recvFrame(t, c)); got != "f1" {
		t.Fatalf("esperava f1, recebi %q", got)
	}
	if _, ok := <-c.Send; ok {
		t.Fatal("Send deveria estar fechado após a política CloseClient")
	}
	if h.ActiveConnections() != 0 {
		t.Fatalf("active = %d, esperava 0", h.ActiveConnections())
	}
}

func TestUnregisterEIdempotente(t *testing.T) {
	h := startHub(t, Options{})

	c := h.NewClient([]string{"t"})
	h.Register(c)
	waitFor(t, func() bool { return h.ActiveConnections() == 1 })

	h.Unregister(c)
	h.Unregister(c) // segunda chamada não pode dar panic nem corromper estado
	waitFor(t, func() bool { return h.ActiveConnections() == 0 })

	h.Broadcast("t", []byte("depois"))
	time.Sleep(20 * time.Millisecond)
	if h.Delivered() != 0 {
		t.Fatalf("delivered = %d, cliente removido não deveria receber", h.Delivered())
	}
}

// TestConcorrenciaSemRaces estressa registro, desregistro, broadcast e leitura
// simultâneos. O objetivo é o detector de corrida: `go test -race ./...`.
func TestConcorrenciaSemRaces(t *testing.T) {
	h := startHub(t, Options{ClientBufferSize: 8, OnBufferFull: DropOldest})

	stop := make(chan struct{})
	var producers sync.WaitGroup
	for p := 0; p < 4; p++ {
		producers.Add(1)
		go func() {
			defer producers.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
					h.Broadcast("carga", []byte(fmt.Sprintf("m%d", i)))
				}
			}
		}()
	}

	var clients sync.WaitGroup
	for i := 0; i < 50; i++ {
		clients.Add(1)
		go func() {
			defer clients.Done()
			c := h.NewClient([]string{"carga"})
			h.Register(c)
			for j := 0; j < 20; j++ {
				select {
				case _, ok := <-c.Send:
					if !ok {
						return
					}
				case <-time.After(100 * time.Millisecond):
				}
			}
			h.Unregister(c)
			for range c.Send { // drena até o Hub fechar o channel
			}
		}()
	}

	clients.Wait()
	close(stop)
	producers.Wait()

	waitFor(t, func() bool { return h.ActiveConnections() == 0 })
}
