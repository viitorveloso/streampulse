// Package metrics expõe as métricas Prometheus do serviço.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/LercZin/streampulse/internal/hub"
)

// EventsReceived conta os eventos recebidos via gRPC.
var EventsReceived = promauto.NewCounter(prometheus.CounterOpts{
	Name: "streampulse_events_received_total",
	Help: "Eventos recebidos via gRPC.",
})

// BrokerPublishErrors conta falhas ao propagar eventos via Redis.
var BrokerPublishErrors = promauto.NewCounter(prometheus.CounterOpts{
	Name: "streampulse_broker_publish_errors_total",
	Help: "Falhas ao publicar eventos no Redis Pub/Sub.",
})

// DeliveryLatency mede a latência entre a chegada do evento no Hub e a
// colocação no buffer do cliente.
var DeliveryLatency = promauto.NewHistogram(prometheus.HistogramOpts{
	Name:    "streampulse_delivery_latency_seconds",
	Help:    "Latência entre ingestão no Hub e entrega ao buffer do cliente.",
	Buckets: []float64{.0001, .0005, .001, .005, .01, .05, .1, .5, 1},
})

// RegisterHub expõe os contadores internos do Hub como métricas, lendo os
// atomics diretamente — o Hub continua sem dependência de Prometheus.
func RegisterHub(h *hub.Hub) {
	promauto.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "streampulse_active_connections",
		Help: "Conexões WebSocket ativas.",
	}, func() float64 { return float64(h.ActiveConnections()) })

	promauto.NewCounterFunc(prometheus.CounterOpts{
		Name: "streampulse_messages_delivered_total",
		Help: "Mensagens colocadas em buffers de clientes.",
	}, func() float64 { return float64(h.Delivered()) })

	promauto.NewCounterFunc(prometheus.CounterOpts{
		Name: "streampulse_messages_dropped_total",
		Help: "Mensagens descartadas por backpressure.",
	}, func() float64 { return float64(h.Dropped()) })

	promauto.NewCounterFunc(prometheus.CounterOpts{
		Name: "streampulse_connections_closed_backpressure_total",
		Help: "Conexões encerradas pela política de backpressure close.",
	}, func() float64 { return float64(h.ClosedByBackpressure()) })
}

// Handler retorna o handler HTTP de /metrics.
func Handler() http.Handler { return promhttp.Handler() }
