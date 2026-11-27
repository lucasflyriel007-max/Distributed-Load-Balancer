# Distributed Load Balancer

A distributed HTTP load balancer built with Go. It distributes incoming requests across multiple backend servers using a Least Connections strategy, with Round Robin as a tie-breaker.

## Features

- Least Connections load balancing
- Backend health checks and automatic unhealthy-node exclusion
- Request retries for eligible requests
- Configurable timeouts and graceful shutdown
- Prometheus metrics and Grafana dashboards
- Docker Compose deployment

## Architecture

The load balancer receives HTTP requests and forwards them to available backend instances. Health checks monitor backend availability, while Prometheus collects metrics for monitoring through Grafana.

## Tech Stack

- **Language:** Go
- **Monitoring:** Prometheus, Grafana
- **Deployment:** Docker, Docker Compose
- **Testing:** Go testing package

## Run Locally

```bash
git clone https://github.com/khaledabbassi92/distributed-lb.git
cd distributed-lb
docker compose up --build
```

The load balancer is available at `http://localhost:8080`.

Grafana: `http://localhost:3000`  
Prometheus: `http://localhost:9090`

Default Grafana credentials: `admin / admin`.

## Project Structure

```text
cmd/          Application entry points
internal/     Load balancing, health checks, configuration
config/       Environment configurations
monitoring/   Prometheus and Grafana configuration
```

