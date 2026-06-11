# Requer `make proto` executado antes do build (código gerado em internal/pb).
FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -ldflags="-s -w" -o /bin/streampulse ./cmd/server

FROM alpine:3.20
RUN adduser -D -u 10001 app
USER app
COPY --from=build /bin/streampulse /usr/local/bin/streampulse
EXPOSE 8080 50051
ENTRYPOINT ["streampulse"]
