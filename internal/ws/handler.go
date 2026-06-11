// Package ws expõe o endpoint WebSocket de entrega e cuida do ciclo de vida
// de cada conexão (handshake, keepalive e encerramento).
package ws

import (
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/gorilla/websocket"

	"github.com/LercZin/streampulse/internal/hub"
)

const (
	writeWait      = 10 * time.Second
	pongWait       = 60 * time.Second
	pingPeriod     = 30 * time.Second
	maxReadBytes   = 512 // clientes não enviam payload, só frames de controle
	maxTopicLength = 128
)

// Handler trata GET /ws?topics=a,b,c.
type Handler struct {
	Hub       *hub.Hub
	MaxTopics int
	Log       *slog.Logger

	upgrader websocket.Upgrader
}

// New cria o handler com defaults sensatos.
func New(h *hub.Hub, log *slog.Logger) *Handler {
	return &Handler{
		Hub:       h,
		MaxTopics: 32,
		Log:       log,
		upgrader: websocket.Upgrader{
			ReadBufferSize:  1024,
			WriteBufferSize: 1024,
			// Roadmap: validar Origin e autenticar via JWT no handshake.
			CheckOrigin: func(*http.Request) bool { return true },
		},
	}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	topics, err := parseTopics(r.URL.Query().Get("topics"), h.MaxTopics)
	if err != "" {
		http.Error(w, err, http.StatusBadRequest)
		return
	}

	conn, upErr := h.upgrader.Upgrade(w, r, nil)
	if upErr != nil {
		// Upgrade já respondeu o erro HTTP ao cliente.
		return
	}

	client := h.Hub.NewClient(topics)
	h.Hub.Register(client)

	go h.writePump(conn, client)
	h.readPump(conn)

	// readPump retornou: o cliente fechou ou a conexão caiu.
	h.Hub.Unregister(client) // idempotente — pode já ter saído por backpressure
}

// readPump consome frames de controle (pong, close) e detecta desconexões.
// Clientes não enviam dados de aplicação; qualquer mensagem é descartada.
func (h *Handler) readPump(conn *websocket.Conn) {
	conn.SetReadLimit(maxReadBytes)
	_ = conn.SetReadDeadline(time.Now().Add(pongWait))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(pongWait))
	})
	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
	}
}

// writePump escreve os frames vindos do Hub e mantém o keepalive por ping.
// Quando o Hub fecha o channel Send (desregistro ou backpressure com política
// "close"), envia um close frame e encerra a conexão.
func (h *Handler) writePump(conn *websocket.Conn, client *hub.Client) {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		_ = conn.Close()
	}()

	for {
		select {
		case frame, ok := <-client.Send:
			_ = conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				_ = conn.WriteMessage(websocket.CloseMessage,
					websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "slow consumer"))
				return
			}
			if err := conn.WriteMessage(websocket.TextMessage, frame); err != nil {
				return
			}

		case <-ticker.C:
			_ = conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

// parseTopics valida e normaliza a lista de tópicos da query string.
// Retorna a lista e uma mensagem de erro vazia em caso de sucesso.
func parseTopics(raw string, max int) ([]string, string) {
	seen := make(map[string]struct{})
	var topics []string
	for _, t := range strings.Split(raw, ",") {
		t = strings.TrimSpace(t)
		if t == "" {
			continue
		}
		if len(t) > maxTopicLength {
			return nil, "tópico excede o tamanho máximo"
		}
		if _, dup := seen[t]; dup {
			continue
		}
		seen[t] = struct{}{}
		topics = append(topics, t)
	}
	if len(topics) == 0 {
		return nil, "informe ao menos um tópico: /ws?topics=a,b"
	}
	if len(topics) > max {
		return nil, "número de tópicos excede o limite"
	}
	return topics, ""
}
