# Architecture and processing guarantees

This is an educational target architecture, not a description of Orbistats' current production internals.

## Logical flow

```mermaid
flowchart LR
  A[Authorized feed adapter] --> B[Bounded async queue]
  B --> C[Validate envelope]
  C -->|valid| D[Normalize]
  C -->|invalid| Q[Quarantine]
  D --> E[Idempotent event store + checkpoint]
  E --> F[Downstream consumers / broker adapter]
  E --> G[Metrics and audit]
```

## Responsibilities

- **Source adapter:** owns protocol details and source-specific parsing. Keep those details out of the canonical domain.
- **Ingestion workers:** bound concurrency and memory; process independent envelopes.
- **Validation:** reject missing or malformed fields. Quarantine failures instead of silently dropping them.
- **Normalization:** map an explicitly defined adapter contract into a small provider-neutral event.
- **Synchronization:** this demo stores a local last-committed source event ID. It is not an Orbistats cursor, sequence number, replay token, or production checkpoint contract.
- **Persistence:** event insertion and checkpoint advancement occur in one SQLite transaction.
- **Delivery:** the example stops at durable local persistence. Add Kafka/RabbitMQ or another broker only when operationally justified.
- **Observability:** counters include received, accepted, duplicate, quarantined and retry totals.

## Delivery semantics

The demo provides at-least-once-friendly processing with idempotent inserts. Replaying the same `(source, source_event_id)` produces one stored event. It does not promise end-to-end exactly-once delivery. A real distributed deployment needs durable broker semantics, explicit partition/order scope, transactional outbox/inbox design, and failure testing.

## Recovery rules

A checkpoint is advanced only after the event is durably inserted. If the source supports documented replay/snapshot semantics, an adapter can use them. Otherwise use a safe overlapping fetch window and deduplicate only where the source contract permits. Never assume every feed exposes cursors or replay.

## Scale-out path

1. Replace in-memory queue with a durable broker when cross-process delivery is required.
2. Replace SQLite with PostgreSQL for shared transactional state.
3. Add Redis only for cache/coordination with explicit expiry and failure behaviour.
4. Add OpenTelemetry traces, Prometheus metrics and dashboards.
5. Add dead-letter replay tooling, backpressure and load tests.
6. Deploy on Kubernetes only when service ownership and scale justify it.
