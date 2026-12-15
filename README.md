# Danube-go client

The Go client library for interacting with [Danube](https://github.com/danube-messaging/danube), an open-source distributed messaging platform written in Rust.

Consult [the documentation](https://danube-docs.dev-state.com/) for supported concepts and platform architecture.

## Install

```bash
go get github.com/danube-messaging/danube-go
```

## Producer

Producers publish messages to topics. A producer connects to a broker, creates a topic (or attaches to an existing one, auto-discovering partitions if `WithPartitions` is omitted), and sends messages.

```go
producer, err := client.NewProducer().
    WithName("my-producer").
    WithTopic("/default/my-topic").
    Build()

producer.Create(ctx)
defer producer.Close()
producer.Send(ctx, payload, attributes)
```

**Reliable dispatch** — messages are persisted to WAL and streamed to consumers with at-least-once delivery:

```go
producer, err := client.NewProducer().
    WithName("my-producer").
    WithTopic("/default/my-topic").
    WithReliableDispatch().
    Build()
```

**Key-Shared routing** — tag messages with a routing key so all messages with the same key go to the same consumer:

```go
producer.SendWithKey(ctx, payload, nil, "order-123")
```

**Partitioned topics** — distribute load across multiple brokers:

```go
producer, err := client.NewProducer().
    WithTopic("/default/my-topic").
    WithName("my-producer").
    WithPartitions(3).
    Build()
```

**Schema registry** — attach a schema subject for producer-side validation or list registered subjects:

```go
producer, err := client.NewProducer().
    WithTopic("/default/my-topic").
    WithName("my-producer").
    WithSchemaSubject("user-events-value").
    Build()

subjects, err := client.Schema().ListSubjects(ctx)

// Any version of a subject, soft-deleted ones included
info, err := client.Schema().GetSubjectVersion(ctx, "user-events-value", 1)

// Soft delete (old messages stay decodable); DeleteVersion and DeleteSubject
// take permanent and force flags
_, err = client.Schema().DeleteSchemaVersion(ctx, "user-events-value", 1)
```

Schema types are `json_schema`, `avro`, `string`, `number` and `bytes`; only JSON Schema and Avro take schema data. Avro payloads are raw Avro datums: the message carries the schema id and version. A schema error (unknown subject or version, version 0) fails `Create` before the producer is registered and matches `errors.Is(err, danube.ErrSchema)`.

## Consumer

Consumers subscribe to topics and receive messages. Four subscription types control how messages are distributed:

| Type | Behavior |
|------|----------|
| `Exclusive` | Single consumer, total ordering |
| `Shared` | Round-robin across consumers |
| `FailOver` | Active-standby failover |
| `KeyShared` | Per-key ordering with multi-consumer parallelism |

```go
consumer, err := client.NewConsumer().
    WithTopic("/default/my-topic").
    WithConsumerName("my-consumer").
    WithSubscription("my-sub").
    WithSubscriptionType(danube.KeyShared).
    WithInitialPosition(danube.InitialPositionEarliest). // read retained messages on reliable topics
    Build()

consumer.Subscribe(ctx)
defer consumer.Close() // notifies broker for immediate FailOver/Exclusive handover
stream, _ := consumer.Receive(ctx)

for msg := range stream {
    fmt.Printf("delivery #%d: %s\n", msg.GetDeliveryCount(), string(msg.GetPayload()))
    consumer.Ack(ctx, msg)
}
```

**Key filtering** — in Key-Shared mode, receive only messages matching specific routing keys:

```go
consumer, err := client.NewConsumer().
    WithTopic("/default/my-topic").
    WithConsumerName("payments-worker").
    WithSubscription("orders-sub").
    WithSubscriptionType(danube.KeyShared).
    WithKeyFilter("payment").
    WithKeyFilter("invoice").
    Build()
```

**Negative acknowledgement & agent task primitives** — reject a message for redelivery, extend visibility leases, checkpoint progress, cancel task trees, or run request-reply:

```go
consumer.Nack(ctx, msg, &delayMs, &reason)
consumer.ExtendLease(ctx, msg, 5000)
consumer.ReportProgress(ctx, msg, []byte(`{"step":2}`), 5000)
consumer.CancelTaskTree(ctx, "/default/tasks", "root-task-1", "aborted")

reply, err := client.RequestReply(ctx, "/default/requests", "/default/replies", []byte("ping"), nil, 5*time.Second)
```

## Examples

Full working examples are available in the [`examples/`](https://github.com/danube-messaging/danube-go/tree/main/examples) directory:

- **[schema_string](examples/schema_string)** — basic producer/consumer
- **[schema_json](examples/schema_json)** — JSON schema with registry
- **[reliable_dispatch](examples/reliable_dispatch)** — at-least-once delivery with acks
- **[multi_partitions](examples/multi_partitions)** — partitioned topic
- **[key_shared](examples/key_shared)** — Key-Shared routing, filtering, and producer with routing keys
- **[request_reply](examples/request_reply)** — correlation-based request-reply messaging

## Running the Broker

Use the [instructions from the documentation](https://danube-docs.dev-state.com/) to run a Danube broker or cluster.

Quick start with Docker:

```bash
cd docker/
docker compose up -d
```

## Contribution

Working on improving and adding new features. Please feel free to contribute or report any issues you encounter.

### Running Tests

```bash
# Unit tests
go test -race -v .

# Start the test broker
cd docker/ && docker compose up -d

# Run integration tests from the repository root
cd .. && go test -race ./integration_tests/ -v -count=1

# Clean up
cd docker/ && docker compose down -v
```

### Updating Proto Definitions

Ensure `proto/DanubeApi.proto` and `proto/SchemaRegistry.proto` match the latest from [danube-core](https://github.com/danube-messaging/danube/tree/main/danube-core/proto). Add the Go package option after `package danube;` / `package danube_schema;`:

```protobuf
option go_package = "github.com/danube-messaging/danube-go/proto";
```

Generate Go code:

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

protoc --proto_path=./proto --go_out=./proto --go-grpc_out=./proto \
  --go_opt=paths=source_relative --go-grpc_opt=paths=source_relative \
  proto/DanubeApi.proto

protoc --proto_path=./proto --go_out=./proto --go-grpc_out=./proto \
  --go_opt=paths=source_relative --go-grpc_opt=paths=source_relative \
  proto/SchemaRegistry.proto
```
