    # Stage 1: build
    FROM golang:1.24-alpine AS builder

    WORKDIR /app

    # Установка зависимостей
    RUN apk add --no-cache git bash ca-certificates

    COPY go.mod go.sum ./
    RUN go mod download

    COPY . ./

    RUN go build -o onchain_realtime ./cmd/onchain_realtime/main.go

    # Stage 2: final image
    FROM alpine:3.21

    WORKDIR /app
    RUN apk add --no-cache ca-certificates

    COPY --from=builder /app/onchain_realtime .x    

    CMD ["./onchain_realtime"]
