# Geração de código requer o protoc instalado:
#   Linux:   apt install protobuf-compiler
#   macOS:   brew install protobuf
#   Windows: scoop install protobuf (ou release oficial do GitHub)

MODULE := github.com/LercZin/streampulse

.PHONY: proto run test race integration load infra-up infra-down build

proto:
	go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
	protoc -I proto \
		--go_out=. --go_opt=module=$(MODULE) \
		--go-grpc_out=. --go-grpc_opt=module=$(MODULE) \
		proto/streampulse/v1/streampulse.proto

run:
	go run ./cmd/server

build:
	CGO_ENABLED=0 go build -ldflags="-s -w" -o bin/streampulse ./cmd/server

test:
	go test ./...

race:
	go test -race ./...

integration:
	go test -tags=integration -race ./...

load:
	go run ./cmd/loadgen -connections 10000 -duration 60s

infra-up:
	docker compose up -d

infra-down:
	docker compose down
