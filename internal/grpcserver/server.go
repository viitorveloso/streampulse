// Package grpcserver implementa a ingestão de eventos via gRPC.
package grpcserver

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/LercZin/streampulse/internal/hub"
	"github.com/LercZin/streampulse/internal/metrics"
	"github.com/LercZin/streampulse/internal/pb"
)

// Publisher é o que o servidor precisa do broker. Fica nil em modo
// single-instance (sem Redis).
type Publisher interface {
	Publish(ctx context.Context, topic string, frame []byte) error
}

// envelope é o formato entregue ao cliente WebSocket.
type envelope struct {
	Topic   string          `json:"topic"`
	Payload json.RawMessage `json:"payload"`
	TS      time.Time       `json:"ts"`
}

// Server implementa pb.EventServiceServer.
type Server struct {
	pb.UnimplementedEventServiceServer

	Hub    *hub.Hub
	Broker Publisher // opcional
}

// Publish entrega um evento aos assinantes locais e, se houver broker,
// propaga para as demais instâncias.
func (s *Server) Publish(ctx context.Context, req *pb.PublishRequest) (*pb.PublishResponse, error) {
	if err := s.ingest(ctx, req); err != nil {
		return nil, err
	}
	return &pb.PublishResponse{}, nil
}

// PublishStream recebe eventos em lote via client streaming.
func (s *Server) PublishStream(stream pb.EventService_PublishStreamServer) error {
	var received int64
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stream.SendAndClose(&pb.PublishSummary{Received: received})
		}
		if err != nil {
			return err
		}
		if err := s.ingest(stream.Context(), req); err != nil {
			return err
		}
		received++
	}
}

func (s *Server) ingest(ctx context.Context, req *pb.PublishRequest) error {
	if req.GetTopic() == "" {
		return status.Error(codes.InvalidArgument, "topic é obrigatório")
	}

	// O payload é repassado como JSON. Se não for JSON válido, vira string
	// JSON — o cliente sempre recebe um envelope bem formado.
	payload := json.RawMessage(req.GetPayload())
	if !json.Valid(payload) {
		encoded, err := json.Marshal(req.GetPayload())
		if err != nil {
			return status.Error(codes.InvalidArgument, "payload inválido")
		}
		payload = encoded
	}

	frame, err := json.Marshal(envelope{
		Topic:   req.GetTopic(),
		Payload: payload,
		TS:      time.Now().UTC(),
	})
	if err != nil {
		return status.Error(codes.Internal, "falha ao serializar envelope")
	}

	metrics.EventsReceived.Inc()

	// Serializa uma vez, compartilha o mesmo frame com todos os assinantes.
	s.Hub.Broadcast(req.GetTopic(), frame)

	if s.Broker != nil {
		if err := s.Broker.Publish(ctx, req.GetTopic(), frame); err != nil {
			// Entrega local já aconteceu; falha de propagação não derruba a
			// requisição, mas precisa ser visível.
			metrics.BrokerPublishErrors.Inc()
		}
	}
	return nil
}
