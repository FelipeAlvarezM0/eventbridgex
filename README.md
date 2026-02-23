# EventBridgeX

EventBridgeX is a Kafka event processing service built for reliability first:

- deduplication with hard idempotency in PostgreSQL
- controlled retries with exponential backoff and jitter
- dead-letter routing for poison messages
- full attempt audit trail
- operational visibility through structured logs and Prometheus metrics

## Why this service exists

In distributed systems, "at least once" delivery is normal.  
This service makes that safe for business operations.

If the same event arrives multiple times, side effects are executed once.  
If a dependency is temporarily down, the event is retried.  
If the payload is invalid or retries are exhausted, the event goes to DLQ for operators.

## Tech stack

- Java 21
- Spring Boot 3.4.x
- Gradle (Groovy DSL)
- Apache Kafka
- PostgreSQL
- Flyway
- Micrometer + Prometheus
- Logback JSON
- JUnit 5 + Testcontainers
- Docker Compose
- GitHub Actions

## System architecture

```mermaid
flowchart LR
    P[Producer] --> M[eventbridgex.main]
    M --> C[Kafka Consumer Adapter]
    C --> U[ProcessEvent Use Case]
    U --> I[(Idempotency Store)]
    U --> B[Business Handler]
    U --> R[eventbridgex.retry]
    U --> D[eventbridgex.dlq]
    U --> A[(Audit Tables)]
```

## Execution flow (normal path)

```mermaid
sequenceDiagram
    participant K as Kafka
    participant C as Consumer Adapter
    participant U as ProcessEvent Use Case
    participant I as Idempotency Port
    participant B as Business Port
    participant A as Audit Port

    K->>C: consume message
    C->>U: process(envelope, context)
    U->>I: acquire(IN_PROGRESS)
    I-->>U: ACQUIRED
    U->>B: handle business effect
    U->>I: mark SUCCEEDED
    U->>A: write SUCCEEDED attempt
    U-->>C: SUCCESS
    C->>K: ACK
```

## Execution flow (retry path)

```mermaid
sequenceDiagram
    participant K as Kafka
    participant C as Consumer Adapter
    participant U as ProcessEvent Use Case
    participant X as Classifier Port
    participant T as Retry Topic
    participant A as Audit Port

    K->>C: consume message
    C->>U: process(...)
    U->>U: business failure
    U->>X: classify(error, attempt)
    X-->>U: RETRYABLE
    U->>T: publish with x-attempt+1 and x-not-before-epoch-ms
    U->>A: write RETRIED attempt
    U-->>C: RETRY
    C->>K: ACK
```

## Execution flow (DLQ path)

```mermaid
flowchart TD
    E[Processing Error] --> C{Classifier}
    C -->|NON_RETRYABLE| D1[Publish to eventbridgex.dlq]
    C -->|RETRY_EXHAUSTED| D1
    D1 --> D2[Persist dlq_events record]
    D2 --> D3[Persist processing_attempts record]
    D3 --> D4[ACK original Kafka message]
```

## Clean Architecture layout

```text
core/application/port/in      -> use case contracts
core/application/port/out     -> output port contracts
core/application/service      -> use case implementation (framework-agnostic)

kafka/*                       -> inbound/outbound Kafka adapters
api/*                         -> HTTP adapters
processing/*                  -> concrete adapters and policies
persistence/*                 -> JPA entities + repositories
observability/*               -> metrics/logging adapters
config/*                      -> dependency wiring (composition root)
```

## Topics and message contract

### Topics

- `eventbridgex.main`
- `eventbridgex.retry`
- `eventbridgex.dlq`

### Standard headers

- `x-correlation-id`
- `x-event-id`
- `x-attempt`
- `x-reason`
- `x-not-before-epoch-ms`

### Envelope

```json
{
  "eventId": "uuid-optional",
  "type": "ORDER_CREATED",
  "subject": "order-123",
  "occurredAt": "2026-02-22T00:00:00Z",
  "tenantId": "acme",
  "payload": {}
}
```

## Reliability model

- Kafka manual ack (`MANUAL_IMMEDIATE`)
- `enable-auto-commit=false`
- idempotency key inserted before business execution (`IN_PROGRESS`)
- only `SUCCEEDED` blocks duplicates permanently
- retry policy: exponential backoff + jitter
- DLQ for poison events and exhausted retries
- every attempt is persisted for traceability

## Operational endpoints

- `GET /health`
- `GET /ready`
- `GET /metrics`
- `GET /v1/admin/dlq?limit=50` (requires `X-Admin-Token`)
- `POST /v1/admin/dlq/retry` (requires `X-Admin-Token`)

Admin endpoints include a basic in-memory rate limiter.

## Metrics

- `events_consumed_total`
- `events_processed_total`
- `events_duplicate_total`
- `events_retried_total{reason,attempt}`
- `events_dlq_total{reason}`
- `event_processing_latency_ms`
- `kafka_lag`

## Database schema

Flyway migrations:

- `src/main/resources/db/migration/V1__init.sql`
- `src/main/resources/db/migration/V2__idempotency_state_and_dlq_enrichment.sql`

Main tables:

- `processed_events`
- `processing_attempts`
- `dlq_events`

## Running locally

### Prerequisites

- JDK 21
- Docker

`JAVA_HOME` must point to JDK 21, or Gradle toolchain download must be enabled.

### Option A: run with Gradle

```powershell
.\gradlew.bat bootRun
```

### Option B: full stack with Docker Compose

```bash
docker compose up --build
```

Service URL: `http://localhost:8080`

## Testing

Unit tests:

```powershell
.\gradlew.bat test
```

Integration tests (Kafka + PostgreSQL Testcontainers):

```powershell
.\gradlew.bat integrationTest
```

Covered scenarios:

- success
- duplicate
- retry then success
- non-retryable to DLQ
- crash safety (failure after retry publish, before ACK)
- idempotency under concurrent duplicates

## CI

GitHub Actions workflow: `.github/workflows/ci.yml`

Pipeline:

1. checkout
2. setup Java 21
3. run unit tests
4. run integration tests
5. upload test reports on failure
