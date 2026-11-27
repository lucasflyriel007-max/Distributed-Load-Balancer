# Distributed Load Balancer

A distributed HTTP load balancer built with Go. The system distributes incoming requests across multiple backend instances and handles backend failures through health checks and automatic failover.

## Features

- **Load Balancing:** Distributes incoming HTTP traffic across backend instances.
- **Health Checks:** Detects unavailable backend instances.
- **Automatic Failover:** Excludes unhealthy backends from request distribution.
- **Fault Tolerance:** Continues serving requests when individual backends fail.
- **Automated Testing:** Go test suite for application functionality.
- **CI/CD:** GitHub Actions automates testing and build verification.
- **Monitoring:** Prometheus metrics and Grafana dashboards.
- **Alerting:** Prometheus alerts for backend failures and system conditions.
- **Containerization:** Docker and Docker Compose.

## Architecture

The system consists of a Go load balancer, multiple backend instances, and a monitoring stack.

- **Load Balancer:** Handles incoming requests and backend selection.
- **Backends:** Process requests independently.
- **Prometheus:** Collects application metrics.
- **Grafana:** Displays traffic, latency, errors, connections, and backend health.

## Tech Stack

Go · Docker · Docker Compose · Prometheus · Grafana · GitHub Actions

## Getting Started

Start the environment:

```bash
docker compose up --build
```

Run tests locally:

```bash
go test ./...
```

## Monitoring

Grafana provides visibility into request throughput, P95 latency, error rates, backend availability, active connections, and firing alerts.
