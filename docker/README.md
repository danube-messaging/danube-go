# Danube Test Cluster

Minimal single-broker setup for running integration tests locally (zero config files).

## Prerequisites

- Docker Engine 20.10+
- Docker Compose 2.0+

## Start

```bash
cd docker/
docker compose up -d
```

## Verify

```bash
docker compose ps
# The broker should show "Up" / "healthy"
```

## Run Integration Tests

```bash
# From the repository root
go test -race ./integration_tests/ -v -count=1
```

The tests connect to `http://127.0.0.1:6650` by default. Override with:

```bash
DANUBE_BROKER_URL=http://your-host:6650 go test -race ./integration_tests/ -v -count=1
```

## Stop

```bash
docker compose down -v   # -v removes volumes for a fresh start
```

## Architecture

- **Unified `danube` image** (`ghcr.io/danube-messaging/danube:latest`) with zero YAML config files
- **Single-node Raft cluster** (`danube up cluster --single-node`)
- **Shared gRPC port** on `6650` (client, admin, schema registry) and metrics on `9040`
- Broker advertises as `127.0.0.1:6650` so topic lookups resolve from the host
