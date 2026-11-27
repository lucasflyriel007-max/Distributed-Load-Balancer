
FROM golang:1.27.4-alpine AS builder

WORKDIR /app

COPY go.mod ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -o /loadbalancer ./cmd

RUN CGO_ENABLED=0 GOOS=linux go build -o /backend ./cmd/backend

FROM alpine:latest

WORKDIR /app

COPY --from=builder /loadbalancer /app/loadbalancer
COPY --from=builder /backend /app/backend

EXPOSE 8080

CMD ["/app/loadbalancer"]
