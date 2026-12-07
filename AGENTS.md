# AGENTS.md — Danube Go Client (`danube-go`)

Go SDK for Danube messaging. Mirrors the Rust reference implementation in `danube/danube-client` and proto contracts in `danube/danube-core/proto` (`v0.19.0+`).

## Entry Points

- `client.go`, `connection_manager.go`, `rpc_connection.go`, `auth_service.go`: `NewClient()` builder (`ServiceURL`, `WithTLS`, `WithMTLS`, `WithToken`, `WithTokenSupplier`, `WithInternalBroker`), connection pooling, `ResolveTopicBroker`, `GetBrokerConn`, `GetServiceConn`, `RequestReply`, `Close`.
- `lookup_service.go`: `TopicLookup` and `TopicPartitions` discovery + redirect/proxy resolution.
- `producer_builder.go`, `producer.go`, `topic_producer.go`: fluent producer builder (`WithReliableDispatch`, `WithDispatchStrategy`, `WithPartitions`, schema options), partition auto-discovery when `partitions == 0`, FNV-1a key routing, retry/re-lookup.
- `consumer_builder.go`, `consumer.go`, `topic_consumer.go`: subscription types (`Exclusive`, `Shared`, `FailOver`, `KeyShared`), `InitialPosition` (`InitialPositionLatest`, `InitialPositionEarliest`), `Ack`, `Nack`, `Close` (`CloseConsumer` RPC), and agent primitives (`ExtendLease`, `ReportProgress`, `CancelTaskTree`).
- `schema.go`, `schema_registry_client.go`: `SchemaRegistryClient` (`RegisterSchema`, `GetSchemaByID`, `GetSchemaVersion`, `GetLatestSchema`, `ListVersions`, `ListSubjects`, `CheckCompatibility`, `SetCompatibilityMode`, `DeleteSchemaVersion`, topic schema config).
- `health_check.go`, `retry_manager.go`, `message_router.go`, `message_attrs.go`, `errors.go`.

## Updating Proto Definitions

When syncing `proto/DanubeApi.proto` or `proto/SchemaRegistry.proto` from `danube/danube-core/proto/`:

1. Copy both `.proto` files and re-insert `option go_package = "github.com/danube-messaging/danube-go/proto";` right after `package danube;` / `package danube_schema;`.
2. Regenerate Go stubs using `protoc` (`protoc-gen-go` + `protoc-gen-go-grpc`):
   ```bash
   PATH="$(go env GOPATH)/bin:$PATH" protoc --proto_path=./proto --go_out=./proto --go-grpc_out=./proto \
     --go_opt=paths=source_relative --go-grpc_opt=paths=source_relative \
     proto/DanubeApi.proto proto/SchemaRegistry.proto
   ```

## Invariants & Go Pitfalls

- **Follow redirects & proxy headers**: Always resolve owning broker via `lookupService.handleLookup` and attach `x-danube-broker-url` (`insertProxyHeader`) whenever `proxy == true`.
- **Health-check goroutine lifecycle**: Never bind the background health-check loop to a caller's RPC `ctx` (which may carry a short timeout). Always cancel the previous `healthCheckCancel` before starting a new registration, and keep looping across transient RPC errors until cancelled or the broker returns `HealthCheckResponse_CLOSE`.
- **Retry & cancellation**: Use exponential backoff with 50–100% jitter (`retryManager.calculateBackoff`) and `sleepWithContext` instead of raw `time.Sleep`.
- **Partitioned producer routing**: Keep `messageRouter.roundRobin()` atomic (`atomic.Uint64`) and keep `fnv1aHash` matching `danube-client`'s FNV-1a key routing.
- **API stability**: Treat public builder/method renames as breaking changes (preserve existing methods such as `WithDispatchStrategy` alongside `WithReliableDispatch`).

## Validation & Testing

Always run build, vet, and unit tests with the race detector after edits:

```bash
go build ./...
go vet ./...
go test -race -v .
```

To run the full integration suite against a local single-node broker (`ghcr.io/danube-messaging/danube:latest`, zero YAML):

```bash
cd docker && docker compose up -d
# Wait for healthy status, then from repo root:
go test -race ./integration_tests/ -v -count=1 -timeout 180s
cd docker && docker compose down -v
```

