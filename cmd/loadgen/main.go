// Command loadgen abre N conexões WebSocket simultâneas e mede a taxa de
// mensagens recebidas. Use junto com publicações via gRPC para medir a
// capacidade de fan-out do serviço.
//
// Exemplo:
//
//	go run ./cmd/loadgen -connections 10000 -duration 60s -topics carga
package main

import (
	"flag"
	"fmt"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

func main() {
	var (
		addr     = flag.String("addr", "localhost:8080", "host:porta do StreamPulse")
		topics   = flag.String("topics", "carga", "tópicos assinados, separados por vírgula")
		conns    = flag.Int("connections", 1000, "número de conexões simultâneas")
		duration = flag.Duration("duration", 30*time.Second, "duração do teste")
		ramp     = flag.Duration("ramp-step", 2*time.Millisecond, "intervalo entre aberturas de conexão")
	)
	flag.Parse()

	u := url.URL{Scheme: "ws", Host: *addr, Path: "/ws", RawQuery: "topics=" + url.QueryEscape(*topics)}

	var (
		connected atomic.Int64
		failed    atomic.Int64
		received  atomic.Int64
		wg        sync.WaitGroup
	)

	deadline := time.Now().Add(*duration)
	stop := make(chan struct{})
	time.AfterFunc(*duration, func() { close(stop) })

	fmt.Printf("abrindo %d conexões em %s (duração %s)\n", *conns, u.String(), *duration)

	for i := 0; i < *conns; i++ {
		select {
		case <-stop:
		default:
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
			if err != nil {
				failed.Add(1)
				return
			}
			connected.Add(1)
			defer func() {
				connected.Add(-1)
				_ = conn.Close()
			}()

			_ = conn.SetReadDeadline(deadline.Add(2 * time.Second))
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
				received.Add(1)
			}
		}()
		time.Sleep(*ramp)
	}

	// Relatório periódico de progresso.
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	start := time.Now()
	var last int64

	for {
		select {
		case <-stop:
			wg.Wait()
			total := received.Load()
			elapsed := time.Since(start).Seconds()
			fmt.Printf("\n--- resultado ---\n")
			fmt.Printf("conexões com falha: %d\n", failed.Load())
			fmt.Printf("mensagens recebidas: %d (%.0f msgs/s na média)\n", total, float64(total)/elapsed)
			if failed.Load() > 0 {
				os.Exit(1)
			}
			return
		case <-ticker.C:
			total := received.Load()
			fmt.Printf("[%5.0fs] conexões=%d msgs=%d (+%d, %.0f/s)\n",
				time.Since(start).Seconds(), connected.Load(), total, total-last, float64(total-last)/5)
			last = total
		}
	}
}
