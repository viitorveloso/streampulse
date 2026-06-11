package ws

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/LercZin/streampulse/internal/hub"
)

func TestParseTopics(t *testing.T) {
	cases := []struct {
		raw     string
		want    []string
		wantErr bool
	}{
		{"a,b", []string{"a", "b"}, false},
		{" a , a ,b", []string{"a", "b"}, false}, // trim + dedup
		{"", nil, true},
		{" , ,", nil, true},
		{strings.Repeat("x", 200), nil, true}, // tópico longo demais
	}
	for _, tc := range cases {
		got, errMsg := parseTopics(tc.raw, 32)
		if tc.wantErr != (errMsg != "") {
			t.Fatalf("parseTopics(%q): erro=%q, esperava erro=%v", tc.raw, errMsg, tc.wantErr)
		}
		if !tc.wantErr && strings.Join(got, ",") != strings.Join(tc.want, ",") {
			t.Fatalf("parseTopics(%q) = %v, esperava %v", tc.raw, got, tc.want)
		}
	}
}

// TestEntregaFimAFim sobe o handler real em um httptest.Server, conecta com um
// cliente gorilla de verdade e valida que um Broadcast no Hub chega como frame
// na conexão.
func TestEntregaFimAFim(t *testing.T) {
	h := hub.New(hub.Options{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go h.Run(ctx)

	srv := httptest.NewServer(New(h, slog.New(slog.NewTextHandler(testWriter{t}, nil))))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws?topics=pedidos.42"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	waitActive(t, h, 1)
	h.Broadcast("pedidos.42", []byte(`{"topic":"pedidos.42"}`))

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, frame, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(frame) != `{"topic":"pedidos.42"}` {
		t.Fatalf("frame inesperado: %s", frame)
	}
}

// TestRejeitaSemTopicos garante 400 quando a query não traz tópicos.
func TestRejeitaSemTopicos(t *testing.T) {
	h := hub.New(hub.Options{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go h.Run(ctx)

	srv := httptest.NewServer(New(h, slog.Default()))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/ws")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, esperava 400", resp.StatusCode)
	}
}

// TestDesconexaoRemoveDoHub valida que fechar a conexão desregistra o cliente.
func TestDesconexaoRemoveDoHub(t *testing.T) {
	h := hub.New(hub.Options{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go h.Run(ctx)

	srv := httptest.NewServer(New(h, slog.Default()))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws?topics=t"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	waitActive(t, h, 1)

	conn.Close()
	waitActive(t, h, 0)
}

func waitActive(t *testing.T, h *hub.Hub, want int64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if h.ActiveConnections() == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("active = %d, esperava %d", h.ActiveConnections(), want)
}

type testWriter struct{ t *testing.T }

func (w testWriter) Write(p []byte) (int, error) {
	w.t.Log(strings.TrimSpace(string(p)))
	return len(p), nil
}
