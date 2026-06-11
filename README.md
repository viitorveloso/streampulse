# StreamPulse

> Motor de notificações em tempo real: ingestão de eventos via gRPC, entrega via WebSocket e escala horizontal com Redis Pub/Sub.

![Go](https://img.shields.io/badge/go-1.22+-00ADD8?logo=go&logoColor=white)
![gRPC](https://img.shields.io/badge/gRPC-protobuf-2DA6B0)
![Redis](https://img.shields.io/badge/redis-pub%2Fsub-DC382D?logo=redis&logoColor=white)
![License](https://img.shields.io/badge/license-MIT-green)

<!-- Quando o dashboard estiver no ar, cole aqui um GIF/screenshot do Grafana mostrando o gráfico de conexões ativas. É a primeira coisa que chama atenção no repo. -->

Sistemas de tempo real — rastreamento de entregas, status de pedidos, cotações, painéis ao vivo — precisam empurrar atualizações para milhares de clientes conectados ao mesmo tempo. Polling HTTP desperdiça recursos; WebSocket sem controle de concorrência derruba o servidor com poucos clientes lentos.

O StreamPulse resolve isso como um microserviço dedicado: serviços internos publicam eventos via **gRPC**, e ele se encarrega de manter as conexões **WebSocket** dos clientes e entregar cada evento apenas para quem assina o tópico correspondente. Rodando em múltiplas instâncias, o **Redis Pub/Sub** garante que um evento publicado em qualquer instância chegue a clientes conectados em todas as outras.

## Arquitetura

```mermaid
flowchart LR
    subgraph servicos["Serviços internos"]
        S1["Serviço de Pedidos"]
        S2["Serviço de Pagamentos"]
    end

    subgraph sp["StreamPulse"]
        G["Servidor gRPC"] --> H["Hub"]
        H --> W["Handler WebSocket"]
    end

    R[("Redis Pub/Sub")]

    S1 -->|gRPC| G
    S2 -->|gRPC| G
    H <-->|fan-out entre instâncias| R
    W -->|WebSocket| C1["Cliente web"]
    W -->|WebSocket| C2["Cliente mobile"]
```

1. Um serviço interno chama `Publish` via gRPC informando tópico e payload.
2. O Hub local entrega a mensagem aos clientes daquela instância e publica no Redis.
3. As demais instâncias recebem via Redis e repetem a entrega para os seus clientes.

## Decisões de projeto

### Hub de conexões sem race conditions

O coração do serviço é o Hub: ele registra e remove conexões e faz o fan-out por tópico. Toda mutação de estado passa por channels (`register`, `unregister`, `broadcast`) consumidos por uma única goroutine — a concorrência é resolvida com as primitivas da própria linguagem, sem locks espalhados pelo código. `go test -race` roda limpo.

### Backpressure por cliente

Cada conexão tem um buffer próprio (channel bufferizado). Um cliente com rede lenta nunca bloqueia o broadcast para os demais: quando o buffer enche, a mensagem mais antiga é descartada ou a conexão é encerrada, conforme configuração. Um cliente ruim não degrada o serviço inteiro.

### Escala horizontal via Redis

O Hub é local à instância. O Redis Pub/Sub faz a ponte entre instâncias, permitindo colocar N réplicas atrás de um load balancer sem que nenhum cliente perca eventos publicados em outra réplica. Sem `REDIS_ADDR` configurado, o serviço roda em modo single-instance, sem dependências externas.

### gRPC na ingestão

A comunicação serviço-a-serviço usa gRPC com Protocol Buffers: contrato tipado, payload binário compacto e suporte a client streaming para publicação em lote. O código gerado fica em `internal/pb` (`make proto`).

## Stack

| Camada | Tecnologia |
|---|---|
| Linguagem | Go 1.22+ |
| Ingestão | gRPC + Protocol Buffers |
| Entrega | WebSocket (`gorilla/websocket`) |
| Fan-out entre instâncias | Redis Pub/Sub |
| Observabilidade | Prometheus + Grafana |
| Testes | `testing` — unitários com `-race` + integração com Redis real |

## Rodando localmente

Pré-requisitos: Go 1.22+, Docker.

```bash
git clone https://github.com/LercZin/streampulse.git
cd streampulse

# sobe Redis, Prometheus e Grafana
docker compose up -d

# gera o código gRPC (requer protoc instalado) e resolve dependências
make proto
go mod tidy

# sobe o serviço
go run ./cmd/server
```

Publicando um evento de teste com [grpcurl](https://github.com/fullstorydev/grpcurl):

```bash
grpcurl -plaintext \
  -d '{"topic": "pedidos.42", "payload": "{\"status\": \"saiu_para_entrega\"}"}' \
  localhost:50051 streampulse.v1.EventService/Publish
```

Conectando um cliente:

```bash
# com websocat, ou qualquer cliente WebSocket
websocat "ws://localhost:8080/ws?topics=pedidos.42"
```

```js
// ou direto do navegador
const ws = new WebSocket("ws://localhost:8080/ws?topics=pedidos.42,promocoes");
ws.onmessage = (e) => console.log(JSON.parse(e.data));
```

## API

### gRPC — ingestão

```proto
service EventService {
  // Publica um evento em um tópico
  rpc Publish(PublishRequest) returns (PublishResponse);

  // Publicação em lote via client streaming
  rpc PublishStream(stream PublishRequest) returns (PublishSummary);
}

message PublishRequest {
  string topic   = 1; // ex: "pedidos.42", "cotacoes.PETR4"
  string payload = 2; // JSON livre, repassado como está ao cliente
}
```

### WebSocket — entrega

```
GET /ws?topics=pedidos.42,promocoes
```

Formato da mensagem entregue:

```json
{
  "topic": "pedidos.42",
  "payload": { "status": "saiu_para_entrega" },
  "ts": "2026-06-11T14:32:08Z"
}
```

## Configuração

| Variável | Default | Descrição |
|---|---|---|
| `GRPC_ADDR` | `:50051` | Endereço do servidor gRPC |
| `WS_ADDR` | `:8080` | Endereço do servidor WebSocket |
| `REDIS_ADDR` | _(vazio)_ | Endereço do Redis. Vazio = modo single-instance |
| `CLIENT_BUFFER_SIZE` | `256` | Mensagens em buffer por conexão |
| `ON_BUFFER_FULL` | `drop_oldest` | Política de backpressure: `drop_oldest` ou `close` |

## Observabilidade

Métricas Prometheus expostas em `/metrics`:

- `streampulse_active_connections` — conexões WebSocket ativas
- `streampulse_events_received_total` — eventos recebidos via gRPC
- `streampulse_messages_delivered_total` — mensagens entregues aos clientes
- `streampulse_messages_dropped_total` — mensagens descartadas por backpressure
- `streampulse_delivery_latency_seconds` — histograma de latência entre ingestão e entrega

O dashboard do Grafana é provisionado automaticamente pelo `docker compose` em `http://localhost:3000` (definições em `deploy/grafana/`).

## Testes

```bash
make test         # unitários
make race         # com detector de race conditions
make integration  # integração (requer Redis: docker compose up -d redis)
```

### Teste de carga

O repositório inclui um gerador de carga que abre N conexões WebSocket simultâneas e mede a taxa de entrega:

```bash
go run ./cmd/loadgen -connections 10000 -duration 60s
```

<!-- Rode o loadgen na sua máquina e registre aqui os resultados reais (hardware, nº de conexões, msgs/s, p99 de latência). Não publique números que você não consiga reproduzir numa entrevista. -->

## Estrutura do projeto

```
cmd/
  server/      # entrypoint do serviço
  loadgen/     # gerador de carga para benchmarks
internal/
  hub/         # gerenciamento de conexões e fan-out por tópico
  grpcserver/  # servidor gRPC de ingestão
  ws/          # handshake e ciclo de vida das conexões WebSocket
  broker/      # ponte com o Redis Pub/Sub
proto/         # contratos .proto
deploy/        # docker-compose, Prometheus e dashboards do Grafana
```

## Roadmap

- [ ] Autenticação JWT no handshake WebSocket
- [ ] Entrega garantida com replay de mensagens (Redis Streams)
- [ ] Compressão `permessage-deflate`
- [ ] Rate limiting por publisher

## Licença

[MIT](LICENSE)
