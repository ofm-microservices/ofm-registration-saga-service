# OFM Registration Saga Service

Owns registration workflow/session; auth, user and mail own credentials, profiles and delivery.

## Ownership and flow

Gateway gRPC; PostgreSQL saga/outbox; NATS commands/results; Kafka CDC/recovery; realtime progress.

## Technologies and libraries

Go, pgx/sqlx, NATS, Kafka, gRPC, Fx, OTel.

| Library | Role |
|---|---|
| `pgx/v5` and `sqlx` | PostgreSQL driver and SQL convenience layer for the service-owned write model. |
| `google.golang.org/grpc` + protobuf | Typed internal RPC APIs and generated wire contracts. |
| `segmentio/kafka-go` | Kafka consumer/producer integration for event, CDC, or recovery flows. |
| `nats.go` | NATS connection and JetStream command/event transport. |
| `go.uber.org/zap` / `ofm-common/pkg/logging` | Structured JSON application logs. |
| `prometheus/client_golang` / shared metrics | Counters, histograms and `/metrics` exposition. |
| OpenTelemetry SDK + OTLP | Distributed trace creation/export; HTTP/gRPC instrumentation where the service has those boundaries. |
| `go.uber.org/fx` | Explicit dependency composition and lifecycle wiring. |

## Environment variables

| Variable | Required / default | Purpose |
|---|---|---|
| `APP_ENV` | Optional; default is configured in code | Selects the runtime environment. |
| `APP_OBSERVABILITY_MODE` | Optional; default is configured in code | Selects production or development transport log detail. |
| `AUTH_SERVICE_ADDRESS` | Optional; default is configured in code | Address of the downstream service gRPC endpoint. |
| `DB_CONN_MAX_LIFETIME` | Optional; default is configured in code | Maximum lifetime for pooled database connections. |
| `DB_HOST` | Optional; default is configured in code | PostgreSQL hostname. |
| `DB_MAX_IDLE_CONNS` | Optional; default is configured in code | Maximum idle database connections. |
| `DB_MAX_OPEN_CONNS` | Optional; default is configured in code | Maximum database connection pool size. |
| `DB_MIGRATIONS_PATH` | Optional; default is configured in code | Migration source path. |
| `DB_MIGRATIONS_TABLE` | Optional; default is configured in code | Schema version tracking table. |
| `DB_NAME` | Optional; default is configured in code | Database name. |
| `DB_PASSWORD` | Optional; default is configured in code | Secret or credential. Supply through a local secret or deployment secret; do not commit real values. |
| `DB_PORT` | Optional; default is configured in code | PostgreSQL port. |
| `DB_SSLMODE` | Optional; default is configured in code | PostgreSQL TLS mode. |
| `DB_USER` | Optional; default is configured in code | Database username. |
| `GRPC_HOST` | Optional; default is configured in code | Internal gRPC listener address. |
| `GRPC_PORT` | Optional; default is configured in code | Internal gRPC listener address. |
| `KAFKA_AUTH_EVENTS_STREAM` | Optional; default is configured in code | Messaging stream identifier. |
| `KAFKA_AUTH_RESULT_DURABLE` | Optional; default is configured in code | Kafka consumer group or durable identity. |
| `KAFKA_LEGACY_NATS_PASSWORD` | Optional; unset unless needed | Secret or credential. Supply through a local secret or deployment secret; do not commit real values. |
| `KAFKA_LEGACY_NATS_URL` | Optional; unset unless needed | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_LEGACY_NATS_USER` | Optional; unset unless needed | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_MAIL_EVENTS_STREAM` | Optional; default is configured in code | Messaging stream identifier. |
| `KAFKA_MAIL_RESULT_DURABLE` | Optional; default is configured in code | Kafka consumer group or durable identity. |
| `KAFKA_REGISTRATION_AUTH_RESULT_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_REGISTRATION_CODE_SENT_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_REGISTRATION_COMPLETED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_REGISTRATION_EVENTS_STREAM` | Optional; default is configured in code | Messaging stream identifier. |
| `KAFKA_REGISTRATION_FAILED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_REGISTRATION_GROUP_ID` | Optional; default is configured in code | Kafka consumer group or durable identity. |
| `KAFKA_REGISTRATION_MAIL_RESULT_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_REGISTRATION_RECOVERY_COMPLETED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_REGISTRATION_RECOVERY_GROUP` | Optional; default is configured in code | Kafka consumer group or durable identity. |
| `KAFKA_REGISTRATION_RECOVERY_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_REGISTRATION_USER_RESULT_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_RESULT_ACK_WAIT` | Optional; default is configured in code | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_RESULT_ADAPTIVE_CHECK_INTERVAL` | Optional; default is configured in code | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_RESULT_ADAPTIVE_ENABLED` | Optional; default is configured in code | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_RESULT_ADAPTIVE_HIGH_BATCH_SIZE` | Optional; default is configured in code | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_RESULT_ADAPTIVE_HIGH_MAX_WAIT` | Optional; default is configured in code | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_RESULT_ADAPTIVE_HIGH_PENDING` | Optional; default is configured in code | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_RESULT_ADAPTIVE_LOW_BATCH_SIZE` | Optional; default is configured in code | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_RESULT_ADAPTIVE_LOW_MAX_WAIT` | Optional; default is configured in code | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_RESULT_ADAPTIVE_MEDIUM_BATCH_SIZE` | Optional; default is configured in code | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_RESULT_ADAPTIVE_MEDIUM_MAX_WAIT` | Optional; default is configured in code | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_RESULT_ADAPTIVE_MEDIUM_PENDING` | Optional; default is configured in code | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_RESULT_BATCH_SIZE` | Optional; default is configured in code | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_RESULT_MAX_DELIVER` | Optional; default is configured in code | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_RESULT_MAX_WAIT` | Optional; default is configured in code | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_RESULT_QUEUE_SIZE` | Optional; default is configured in code | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_RESULT_WORKERS` | Optional; default is configured in code | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_SAGA_AUTH_CREATE_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_SAGA_USER_CREATE_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_USER_EVENTS_STREAM` | Optional; default is configured in code | Messaging stream identifier. |
| `KAFKA_USER_RESULT_DURABLE` | Optional; default is configured in code | Kafka consumer group or durable identity. |
| `LOG_LEVEL` | Optional; default is configured in code | Sets the minimum application log level. |
| `METRICS_ENABLED` | Optional; default is configured in code | Enables or disables the Prometheus endpoint. |
| `METRICS_HOST` | Optional; default is configured in code | Prometheus listener host. |
| `METRICS_PATH` | Optional; default is configured in code | Prometheus scrape path. |
| `METRICS_PORT` | Optional; default is configured in code | Prometheus listener port. |
| `NATS_DURABLE_MAIL_SEND_RESULT` | Optional; default is configured in code | Durable consumer name. |
| `NATS_DURABLE_SAGA_CREATE_PENDING_AUTH_RESULT` | Optional; default is configured in code | Durable consumer name. |
| `NATS_DURABLE_SAGA_CREATE_USER_RESULT` | Optional; default is configured in code | NATS authentication credentials. |
| `NATS_PASSWORD` | Optional; unset unless needed | Secret or credential. Supply through a local secret or deployment secret; do not commit real values. |
| `NATS_RESULT_ACK_WAIT` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_RESULT_ADAPTIVE_CHECK_INTERVAL` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_RESULT_ADAPTIVE_ENABLED` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_RESULT_ADAPTIVE_HIGH_BATCH_SIZE` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_RESULT_ADAPTIVE_HIGH_MAX_WAIT` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_RESULT_ADAPTIVE_HIGH_PENDING` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_RESULT_ADAPTIVE_LOW_BATCH_SIZE` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_RESULT_ADAPTIVE_LOW_MAX_WAIT` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_RESULT_ADAPTIVE_MEDIUM_BATCH_SIZE` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_RESULT_ADAPTIVE_MEDIUM_MAX_WAIT` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_RESULT_ADAPTIVE_MEDIUM_PENDING` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_RESULT_BATCH_SIZE` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_RESULT_MAX_DELIVER` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_RESULT_MAX_WAIT` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_RESULT_QUEUE_SIZE` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_RESULT_WORKERS` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_STREAM_AUTH_EVENTS` | Optional; default is configured in code | JetStream stream name. |
| `NATS_STREAM_MAIL_EVENTS` | Optional; default is configured in code | JetStream stream name. |
| `NATS_STREAM_REGISTRATION_EVENTS` | Optional; default is configured in code | JetStream stream name. |
| `NATS_STREAM_USER_EVENTS` | Optional; default is configured in code | NATS authentication credentials. |
| `NATS_SUBJECT_MAIL_SEND_RESULT` | Optional; default is configured in code | NATS subject or routed command/event name. |
| `NATS_SUBJECT_REGISTRATION_CODE_SENT` | Optional; default is configured in code | NATS subject or routed command/event name. |
| `NATS_SUBJECT_REGISTRATION_COMPLETED` | Optional; default is configured in code | NATS subject or routed command/event name. |
| `NATS_SUBJECT_REGISTRATION_FAILED` | Optional; default is configured in code | NATS subject or routed command/event name. |
| `NATS_SUBJECT_SAGA_CREATE_PENDING_AUTH` | Optional; default is configured in code | NATS subject or routed command/event name. |
| `NATS_SUBJECT_SAGA_CREATE_PENDING_AUTH_RESULT` | Optional; default is configured in code | NATS subject or routed command/event name. |
| `NATS_SUBJECT_SAGA_CREATE_USER` | Optional; default is configured in code | NATS authentication credentials. |
| `NATS_SUBJECT_SAGA_CREATE_USER_RESULT` | Optional; default is configured in code | NATS authentication credentials. |
| `NATS_URL` | Optional; unset unless needed | NATS server URL. |
| `NATS_USER` | Optional; unset unless needed | NATS authentication credentials. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Optional; default is configured in code | OpenTelemetry exporter endpoint or protocol. |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | Optional; default is configured in code | OpenTelemetry exporter endpoint or protocol. |
| `SERVICE_VERSION` | Optional; default is configured in code | Version attached to telemetry resource attributes. |
| `TRACING_ENABLED` | Optional; default is configured in code | Enables OpenTelemetry trace export. |
| `TRACING_SAMPLE_RATIO` | Optional; default is configured in code | Fraction of traces sampled. |
| `USER_SERVICE_ADDRESS` | Optional; default is configured in code | Address of the downstream service gRPC endpoint. |

The table follows the runtime configuration in `config/` (or `internal/config/`). See [`.env.example`](.env.example) for a local template. Never commit real credentials.

## Observability

Services use Uber `zap` structured JSON logs, Prometheus metrics and OpenTelemetry traces. Logs flow through Vector to ClickHouse/Grafana; Prometheus scrapes metrics; OTLP traces flow through the Collector to Tempo/Grafana. See observability configuration in [ofm-infra](https://github.com/ofm-microservices/ofm-infra).

## Tests

`go test ./...` includes Ginkgo/Gomega workflow specs, GoMock downstream boundaries, Testcontainers integration tests, and Testify assertions.

## Local development

```sh
cp .env.example .env
go test ./...
go run ./cmd/registration-saga-service
```

To start the complete local stack, open [ofm-infra](https://github.com/ofm-microservices/ofm-infra) and run `just up`. The service Dockerfile and Helm values are deployment sources.

## Related references

- Shared contracts: [ofm-common](https://github.com/ofm-microservices/ofm-common)
- Local infrastructure: [ofm-infra](https://github.com/ofm-microservices/ofm-infra)
