
FROM golang:1.27.4-alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -o /loadbalancer ./cmd
RUN CGO_ENABLED=0 GOOS=linux go build -o /backend ./cmd/backend

FROM alpine:latest

WORKDIR /app

RUN apk add --no-cache ca-certificates

COPY --from=builder /loadbalancer /app/loadbalancer
COPY --from=builder /backend /app/backend
COPY --from=builder /app/config /app/config

EXPOSE 8080

CMD ["/app/loadbalancer"]
