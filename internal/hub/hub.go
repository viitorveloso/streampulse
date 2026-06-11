// Package hub implementa o núcleo de fan-out do StreamPulse.
//
// Todo o estado (clientes registrados, assinaturas por tópico) é mutado por
// UMA única goroutine — o loop de Run() — que consome os channels register,
// unregister e broadcast. Quem quer alterar o estado envia um evento; o loop
// aplica. Isso elimina race conditions sem espalhar mutexes pelo código e
// torna o invariante fácil de auditar: só o loop toca nos maps e só o loop
// fecha o channel Send de um cliente.
package hub

import (
	"context"
	"sync/atomic"
	"time"
)

// Policy define o que fazer quando o buffer de um cliente enche.
type Policy int

const (
	// DropOldest descarta a mensagem mais antiga do buffer para abrir espaço
	// para a nova. O cliente lento perde histórico, mas continua conectado.
	DropOldest Policy = iota
	// CloseClient encerra a conexão do cliente lento. Útil quando entregar
	// mensagens desatualizadas é pior do que forçar uma reconexão.
	CloseClient
)

// ParsePolicy converte o valor da env ON_BUFFER_FULL em Policy.
func ParsePolicy(s string) (Policy, bool) {
	switch s {
	case "", "drop_oldest":
		return DropOldest, true
	case "close":
		return CloseClient, true
	default:
		return DropOldest, false
	}
}

// Options configura o Hub.
type Options struct {
	// ClientBufferSize é o tamanho do buffer de mensagens por conexão.
	ClientBufferSize int
	// OnBufferFull é a política de backpressure aplicada a clientes lentos.
	OnBufferFull Policy
	// BroadcastBuffer é o tamanho da fila de eventos de entrada do Hub.
	BroadcastBuffer int
	// ObserveDelivery, se definido, recebe a latência entre a chegada do
	// evento no Hub e a colocação no buffer do cliente (usado pelas métricas).
	ObserveDelivery func(time.Duration)
}

func (o *Options) withDefaults() {
	if o.ClientBufferSize <= 0 {
		o.ClientBufferSize = 256
	}
	if o.BroadcastBuffer <= 0 {
		o.BroadcastBuffer = 1024
	}
}

// Client representa uma conexão WebSocket do ponto de vista do Hub.
//
// O transporte (pacote ws) consome o channel Send e escreve os frames na
// conexão. Quando Send é fechado pelo Hub — desregistro ou backpressure com
// política CloseClient — o transporte deve encerrar a conexão.
type Client struct {
	// Send entrega os frames prontos para escrita na conexão.
	Send   chan []byte
	topics []string
}

// Topics retorna os tópicos assinados pelo cliente.
func (c *Client) Topics() []string { return c.topics }

type message struct {
	topic    string
	frame    []byte
	enqueued time.Time
}

// Hub registra conexões, mantém o índice de assinaturas por tópico e faz o
// fan-out das mensagens.
type Hub struct {
	opts Options

	register   chan *Client
	unregister chan *Client
	broadcast  chan message

	// Estado interno: acessado SOMENTE pela goroutine de Run().
	clients map[*Client]struct{}
	topics  map[string]map[*Client]struct{}

	// Contadores expostos para métricas (leitura segura de qualquer goroutine).
	active        atomic.Int64
	delivered     atomic.Int64
	dropped       atomic.Int64
	closedBySlack atomic.Int64
}

// New cria um Hub. Chame Run em uma goroutine antes de usar.
func New(opts Options) *Hub {
	opts.withDefaults()
	return &Hub{
		opts:       opts,
		register:   make(chan *Client),
		unregister: make(chan *Client),
		broadcast:  make(chan message, opts.BroadcastBuffer),
		clients:    make(map[*Client]struct{}),
		topics:     make(map[string]map[*Client]struct{}),
	}
}

// NewClient cria um cliente com o buffer configurado no Hub.
func (h *Hub) NewClient(topics []string) *Client {
	return &Client{
		Send:   make(chan []byte, h.opts.ClientBufferSize),
		topics: topics,
	}
}

// Register inscreve o cliente nos seus tópicos.
func (h *Hub) Register(c *Client) { h.register <- c }

// Unregister remove o cliente e fecha seu channel Send. É idempotente: o
// transporte pode chamar ao detectar desconexão mesmo que o Hub já tenha
// removido o cliente por backpressure.
func (h *Hub) Unregister(c *Client) { h.unregister <- c }

// Broadcast envia um frame para todos os assinantes do tópico. O frame é
// serializado uma única vez pelo chamador e compartilhado entre os clientes;
// ninguém deve mutá-lo depois.
func (h *Hub) Broadcast(topic string, frame []byte) {
	h.broadcast <- message{topic: topic, frame: frame, enqueued: time.Now()}
}

// ActiveConnections retorna o número de clientes registrados.
func (h *Hub) ActiveConnections() int64 { return h.active.Load() }

// Delivered retorna o total de mensagens colocadas em buffers de clientes.
func (h *Hub) Delivered() int64 { return h.delivered.Load() }

// Dropped retorna o total de mensagens descartadas por backpressure.
func (h *Hub) Dropped() int64 { return h.dropped.Load() }

// ClosedByBackpressure retorna o total de conexões encerradas pela política
// CloseClient.
func (h *Hub) ClosedByBackpressure() int64 { return h.closedBySlack.Load() }

// Run processa os eventos do Hub até o contexto ser cancelado. Deve rodar em
// exatamente uma goroutine. No encerramento, todos os clientes são removidos
// e seus channels fechados, sinalizando aos transportes que fechem as
// conexões.
func (h *Hub) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			for c := range h.clients {
				h.remove(c)
			}
			return

		case c := <-h.register:
			h.add(c)

		case c := <-h.unregister:
			h.remove(c)

		case msg := <-h.broadcast:
			h.deliver(msg)
		}
	}
}

func (h *Hub) add(c *Client) {
	if _, ok := h.clients[c]; ok {
		return
	}
	h.clients[c] = struct{}{}
	for _, t := range c.topics {
		set := h.topics[t]
		if set == nil {
			set = make(map[*Client]struct{})
			h.topics[t] = set
		}
		set[c] = struct{}{}
	}
	h.active.Add(1)
}

func (h *Hub) remove(c *Client) {
	if _, ok := h.clients[c]; !ok {
		return // já removido (idempotência)
	}
	delete(h.clients, c)
	for _, t := range c.topics {
		if set := h.topics[t]; set != nil {
			delete(set, c)
			if len(set) == 0 {
				delete(h.topics, t)
			}
		}
	}
	close(c.Send) // seguro: só o loop do Hub escreve em Send
	h.active.Add(-1)
}

// deliver faz o fan-out de uma mensagem sem nunca bloquear o loop do Hub.
// Cliente com buffer cheio não segura a entrega para os demais: a política
// de backpressure decide entre descartar a mensagem mais antiga dele ou
// encerrar a conexão.
func (h *Hub) deliver(msg message) {
	set := h.topics[msg.topic]
	for c := range set {
		select {
		case c.Send <- msg.frame:
			h.delivered.Add(1)
			h.observe(msg.enqueued)
			continue
		default:
		}

		// Buffer cheio: aplica a política.
		switch h.opts.OnBufferFull {
		case DropOldest:
			// Abre espaço descartando a mais antiga. O select interno é
			// não-bloqueante porque o consumidor (writer do WebSocket) pode
			// ter drenado o buffer entre os dois selects.
			select {
			case <-c.Send:
				h.dropped.Add(1)
			default:
			}
			select {
			case c.Send <- msg.frame:
				h.delivered.Add(1)
				h.observe(msg.enqueued)
			default:
				h.dropped.Add(1)
			}

		case CloseClient:
			h.dropped.Add(1)
			h.closedBySlack.Add(1)
			h.remove(c) // deletar a chave corrente durante o range é seguro em Go
		}
	}
}

func (h *Hub) observe(enqueued time.Time) {
	if h.opts.ObserveDelivery != nil {
		h.opts.ObserveDelivery(time.Since(enqueued))
	}
}
