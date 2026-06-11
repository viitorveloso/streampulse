// Command server é o entrypoint do StreamPulse.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/LercZin/streampulse/internal/broker"
	"github.com/LercZin/streampulse/internal/config"
	"github.com/LercZin/streampulse/internal/grpcserver"
	"github.com/LercZin/streampulse/internal/hub"
	"github.com/LercZin/streampulse/internal/metrics"
	"github.com/LercZin/streampulse/internal/pb"
	"github.com/LercZin/streampulse/internal/ws"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))

	if err := run(log); err != nil {
		log.Error("encerrando com erro", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Hub: o ciclo de vida dele é o último a encerrar, para drenar as
	// conexões depois que os servidores pararem de aceitar trabalho novo.
	hubCtx, stopHub := context.WithCancel(context.Background())
	defer stopHub()

	h := hub.New(hub.Options{
		ClientBufferSize: cfg.ClientBufferSize,
		OnBufferFull:     cfg.OnBufferFull,
		ObserveDelivery:  func(d time.Duration) { metrics.DeliveryLatency.Observe(d.Seconds()) },
	})
	metrics.RegisterHub(h)

	hubDone := make(chan struct{})
	go func() {
		defer close(hubDone)
		h.Run(hubCtx)
	}()

	// Broker (opcional): sem REDIS_ADDR o serviço roda single-instance.
	var pub grpcserver.Publisher
	if cfg.RedisAddr != "" {
		b, err := broker.New(ctx, cfg.RedisAddr, h, log)
		if err != nil {
			return err
		}
		defer b.Close()
		go b.Run(hubCtx)
		pub = b
		log.Info("redis pub/sub habilitado", "addr", cfg.RedisAddr)
	} else {
		log.Info("modo single-instance (REDIS_ADDR vazio)")
	}

	// Servidor HTTP: WebSocket, métricas e health check.
	mux := http.NewServeMux()
	mux.Handle("/ws", ws.New(h, log))
	mux.Handle("/metrics", metrics.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	httpSrv := &http.Server{Addr: cfg.WSAddr, Handler: mux}

	// Servidor gRPC de ingestão.
	grpcSrv := grpc.NewServer()
	pb.RegisterEventServiceServer(grpcSrv, &grpcserver.Server{Hub: h, Broker: pub})

	errCh := make(chan error, 2)

	go func() {
		log.Info("websocket/metrics no ar", "addr", cfg.WSAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	go func() {
		lis, err := net.Listen("tcp", cfg.GRPCAddr)
		if err != nil {
			errCh <- err
			return
		}
		log.Info("grpc no ar", "addr", cfg.GRPCAddr)
		if err := grpcSrv.Serve(lis); err != nil {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		log.Info("sinal recebido, encerrando")
	case err := <-errCh:
		return err
	}

	// Ordem do shutdown: para de aceitar eventos (gRPC), fecha o HTTP e só
	// então encerra o Hub — que fecha os channels e derruba os WebSockets.
	grpcSrv.GracefulStop()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)

	stopHub()
	<-hubDone

	log.Info("encerrado")
	return nil
}
