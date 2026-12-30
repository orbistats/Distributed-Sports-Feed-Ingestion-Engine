<p align="center"><a href="https://orbistats.com"><img src="assets/banner.png" alt="Distributed Sports Feed Ingestion Engine by Orbistats" width="100%"></a></p>

# Distributed Sports Feed Ingestion Engine

**A practical reference implementation for receiving, validating, normalizing, synchronizing and durably processing sports-feed events across concurrent workers.**

[![CI](https://github.com/orbistats/distributed-sports-feed-ingestion-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/orbistats/distributed-sports-feed-ingestion-engine/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

> This repository is an educational, provider-neutral implementation. It is **not** a representation of Orbistats' current production internals, and it is not an official Orbistats SDK. Demo events are synthetic.

## 1. What this repository builds

Sports-data platforms often receive updates from multiple authorized feeds and APIs. Those updates may arrive at different rates, contain source-specific shapes, be duplicated, arrive out of order, or be interrupted by network and infrastructure failures. A reliable ingestion system must make those conditions explicit rather than treating ingestion as a simple HTTP request followed by a database insert.

This project demonstrates the engineering path from a raw source envelope to a durable canonical event:

1. **Acquire** — a source adapter receives a record and attaches source identity, receive time, schema version and correlation metadata.
2. **Validate** — required fields, types and timestamps are checked; malformed records are quarantined.
3. **Normalize** — source-specific data is mapped into a small provider-neutral event model.
4. **Synchronize** — a local checkpoint is advanced only after durable processing; repeated deliveries are handled idempotently.
5. **Publish boundary** — the architecture documents where a durable event broker can be introduced for independent consumers.
6. **Persist** — event history and checkpoint state are committed transactionally in the local reference implementation.
7. **Observe** — counters expose accepted, duplicate, retry and quarantine outcomes.

The code intentionally uses a synthetic adapter and SQLite so that a clean checkout can run without an API key, licensed feed or external infrastructure. The same boundaries can later be backed by authorized provider adapters, PostgreSQL, Kafka/RabbitMQ, Redis and OpenTelemetry when requirements justify them.

## 2. About Orbistats

Orbistats — **Sports Data, Powered by Precision** — provides sports-data API resources for developers building applications and data products. Its public product and documentation entry points include sports data, live scores, statistics, odds, historical data, WebSocket and webhook resources. Developers should use the current official documentation as the source of truth for routes, authentication, parameters, schemas and availability.

- [Orbistats website](https://orbistats.com/)
- [API overview](https://orbistats.com/api/)
- [Developer documentation](https://doc.orbistats.com/)
- [Sports Data API](https://orbistats.com/api/sports-data-api.html)
- [Live Scores API](https://orbistats.com/api/live-scores-api.html)
- [Sports Statistics API](https://orbistats.com/api/sports-statistics-api.html)
- [Odds API](https://orbistats.com/api/odds-api.html)
- [Historical Sports Data API](https://orbistats.com/api/historical-sports-data-api.html)
- [WebSocket API](https://orbistats.com/api/websocket-api.html)
- [Webhooks API](https://orbistats.com/api/webhooks-api.html)
- [Pricing](https://orbistats.com/pricing.html)

The links above are contextual developer resources, not claims that this repository calls every listed product. No Orbistats endpoint or response contract is hard-coded in this demo. The integration checklist in [`docs/orbistats-integration.md`](docs/orbistats-integration.md) explains what must be verified before implementing a real adapter.

## 3. Architecture overview

```mermaid
flowchart LR
  A[Authorized source adapter] --> B[Bounded async queue]
  B --> C[Ingestion workers]
  C --> D[Validate envelope]
  D -->|valid| E[Normalize canonical event]
  D -->|invalid| Q[Quarantine]
  E --> F[Idempotent persistence]
  F --> G[Durable checkpoint]
  F --> H[Broker / downstream consumers]
  F --> I[Metrics and audit]
```

### Core components

| Component | Responsibility | Current implementation |
|---|---|---|
| Source adapter | Provider protocol and source-specific parsing | `SyntheticFeedAdapter` only |
| Worker pool | Concurrent processing with bounded queue | `asyncio.Queue` + asyncio workers |
| Validator | Reject malformed envelopes | Required demo fields + ISO-8601 timestamp validation |
| Normalizer | Map adapter payload into canonical event | Provider-neutral dataclass |
| Idempotency | Prevent duplicate event insertion | SHA-256 key from source + source event ID |
| Checkpoint | Record last durably processed source event ID | SQLite checkpoint table |
| Quarantine | Preserve invalid payload and error | SQLite quarantine table |
| Observability | Count pipeline outcomes | In-process metrics snapshot |
| Event backbone | Fan out to independent consumers | Documented extension point; no broker dependency in demo |

For the fuller design, service boundaries and failure semantics see [`docs/architecture.md`](docs/architecture.md).

## 4. Quickstart

### Requirements

- Python 3.11 or newer
- Git
- No external database, broker or Orbistats API key is required for the synthetic demo

### Install

```bash
git clone https://github.com/orbistats/distributed-sports-feed-ingestion-engine.git
cd distributed-sports-feed-ingestion-engine
python -m venv .venv

# Linux/macOS
source .venv/bin/activate

# Windows PowerShell
# .venv\Scripts\Activate.ps1

python -m pip install -e ".[dev]"
```

### Run the demo

```bash
sports-ingest-demo --count 20 --db ./data/ingestion.db
```

Or run it as a module:

```bash
PYTHONPATH=src python -m ingestion_engine.demo --count 20
```

Expected output is a Python dictionary containing result count, pipeline counters, stored event count and quarantine count. Exact timestamps are generated at runtime. All generated records are synthetic and do not describe real matches.

### Run tests

```bash
pytest -q
ruff check .
```

## 5. Code walkthrough

### Envelope

`RawEnvelope` wraps an opaque source payload with source name, source event ID, receive timestamp, schema version and optional correlation ID. It computes a deterministic idempotency key from the source identity pair. A production adapter should use documented stable identifiers and preserve provider IDs rather than inventing them.

### Validation and normalization

The demo's deliberately small input contract requires `sport`, `event_type` and an ISO-8601 `occurred_at`. These are **demo contract fields**, not a statement about Orbistats response field names. The normalizer preserves remaining attributes and records source provenance.

### Transactional checkpointing

`SQLiteEventStore.commit_event_and_checkpoint()` inserts an event using a unique primary key and advances that source's local checkpoint in the same transaction. The checkpoint is advanced only after the durable event write. Reprocessing the same event returns a duplicate result without creating a second row.

### Retry and quarantine

The pipeline retries failures with exponential backoff and jitter. After the configured attempt budget is exhausted, it writes the original payload and error summary to quarantine. Validation errors are retried in this teaching example to keep the failure path easy to inspect; a production policy may classify permanent validation failures as immediate quarantine and retry only transient failures.

### Backpressure

The `asyncio.Queue` has a configurable maximum size. Producers wait when the queue is full, limiting unbounded in-memory growth. This is a single-process demonstration; multi-process deployments should use a durable broker and explicitly define retention, ordering, redelivery and dead-letter policies.

## 6. Configuration

| Setting | Default | Meaning |
|---|---:|---|
| `workers` | `4` | Concurrent processing workers |
| `max_attempts` | `4` | Maximum attempts per envelope |
| `base_retry_seconds` | `0.05` | Base exponential-backoff delay |
| `queue_size` | `256` | Maximum queued envelopes |
| database path | `:memory:` in tests | SQLite file path for local persistence |

See `.env.example` for suggested environment names. The current demo CLI uses explicit arguments; production configuration loading is an extension point.

## 7. Reliability and correctness patterns

- **Duplicate delivery:** stable event identity + durable uniqueness constraint.
- **Out-of-order delivery:** add documented sequence/version checks and state-transition rules where the source provides reliable ordering metadata.
- **Transient failure:** bounded exponential backoff with jitter and observable retry count.
- **Poison message:** quarantine invalid or repeatedly failing records for safe inspection.
- **Connection loss:** source adapters should reconnect and resubscribe only according to the source protocol.
- **Data gaps:** use documented snapshot/replay mechanisms when supported; otherwise use a safe overlapping fetch window and deduplicate only where allowed.
- **Broker outage:** introduce durable buffering and controlled backpressure before claiming production-grade recovery.
- **State rebuild:** retain immutable event history and make projections rebuildable where feasible.

This sample does not implement a real broker, multi-node lease, source replay, snapshot recovery, exactly-once delivery, or cross-region failover. Those are explicit future engineering tasks, not hidden claims.

## 8. Security and data governance

- Keep API keys and tokens out of source control.
- Use environment variables for local development and a managed secret store in production.
- Separate source credentials, internal service identities and customer-facing credentials.
- Scope tenant-specific queries, caches, subscriptions and audit records by tenant before multi-tenant deployment.
- Publish synthetic or explicitly approved sanitized samples only.
- Confirm redistribution rights and retention obligations before storing real provider payloads.
- Avoid logging secrets or sensitive customer data.

See [`SECURITY.md`](SECURITY.md).

## 9. Testing strategy

The included tests cover:

- successful event ingestion and checkpoint advancement;
- duplicate delivery and idempotency;
- malformed payload quarantine after the retry budget;
- concurrent processing with a bounded queue;
- invalid worker configuration.

A production readiness suite should additionally include adapter contract tests, forced disconnect/reconnect, process crash between source read and commit, database failure, broker outage, out-of-order updates, poison-message replay, load tests and end-to-end freshness measurement. Benchmark claims should be published only with reproducible hardware, dataset, concurrency and test-condition details.

## 10. Suggested production evolution

| Stage | Capability | Exit evidence |
|---|---|---|
| 1. Contract verification | Audit authorized feed routes, schemas, auth, data rights and delivery semantics | Approved contract matrix |
| 2. Foundation | CI, diagrams, configuration, security and reproducible local environment | Clean checkout + passing CI |
| 3. Core path | One end-to-end adapter, durable persistence and observable processing | Working integration tests |
| 4. Resilience | Idempotency, retries, backpressure, quarantine and recovery | Failure scenarios demonstrated |
| 5. Scale | PostgreSQL, broker, metrics/traces and reproducible benchmarks | Measured limits and operational runbooks |
| 6. Publish | Versioned releases, docs, examples and maintenance ownership | Publicly maintainable release |

Candidate technologies from the architecture blueprint include .NET/C#, Python and TypeScript for services; Kafka or RabbitMQ for messaging; PostgreSQL for transactional state; Redis for cache/coordination; OpenTelemetry, Prometheus and Grafana for observability; Docker and Kubernetes for deployment where justified.

## 11. Repository layout

```text
.
├── assets/banner.png
├── docs/
│   ├── architecture.md
│   └── orbistats-integration.md
├── examples/synthetic_events.json
├── src/ingestion_engine/
│   ├── adapters.py
│   ├── demo.py
│   ├── metrics.py
│   ├── models.py
│   ├── normalization.py
│   ├── pipeline.py
│   ├── store.py
│   └── validation.py
├── tests/test_pipeline.py
├── .github/workflows/ci.yml
├── CONTRIBUTING.md
├── SECURITY.md
├── SUPPORT.md
├── CHANGELOG.md
├── LICENSE
├── pyproject.toml
└── README.md
```

## 12. Repository metadata

**Description**

> Reference implementation of a distributed sports feed ingestion pipeline with async workers, validation, normalization, idempotency, checkpoints, retries and quarantine.

**Website**

https://orbistats.com

**Suggested GitHub topics**

`sports-data` · `sports-api` · `data-ingestion` · `distributed-systems` · `event-processing` · `real-time-data` · `asyncio` · `python` · `sqlite` · `idempotency` · `data-pipeline` · `observability` · `orbistats`

**Suggested repository URL after creation**

`https://github.com/orbistats/distributed-sports-feed-ingestion-engine`

## 13. Contextual backlink and developer discovery plan

The README links to Orbistats pages only where they provide a useful next step. A GitHub link is not a guaranteed ranking boost; the objective is genuine developer discovery, referral traffic, citations and adoption.

1. **GitHub About section:** add `https://orbistats.com` as the website and the concise description above.
2. **Organization profile:** link the website and [developer documentation](https://doc.orbistats.com/) from the Orbistats organization README.
3. **Relevant tutorials:** link to the exact product page only when a tutorial actually demonstrates that product. Avoid placing every product link in every repository.
4. **Postman:** publish a collection only after every method, route, auth header and response assertion has been verified against current documentation.
5. **Package registries:** publish NuGet/PyPI/npm packages only when a real, tested and maintained SDK exists. This repository is currently an integration example, not an SDK package.
6. **Developer directories:** submit a useful artifact to APIs.guru, Product Hunt, AlternativeTo or Hugging Face only when eligibility and artifact quality fit the platform.
7. **Community:** answer relevant technical questions with substantive examples; do not use automated comments, fake profiles, paid stars or mass directory spam.
8. **Maintenance:** keep links, examples, releases and security guidance current. Retire stale examples rather than leaving misleading references online.

## 14. Limitations and contract verification

This repository does not claim that Orbistats exposes any particular cursor, sequence number, snapshot endpoint, replay endpoint, event type, odds market, sport-specific payload, request limit, latency guarantee or SLA. The uploaded architecture blueprint explicitly warns against assuming these capabilities. Verify each route's method, parameters, authentication header, response schema and availability independently against authoritative documentation before implementing a production adapter.

For the relevant Orbistats customer feed, the developer blueprint references `X-Customer-Key` authentication, but it also cautions that this header must not be assumed to apply to every endpoint. Do not paste credentials into examples or CI logs.

## 15. License and disclaimer

Released under the MIT License. This repository is an independent educational reference published in the Orbistats developer-resource context. It is not a substitute for the official API documentation, contractual feed terms or production support. Synthetic examples are not real sports data.

---

**Build reliable data systems. Preserve provenance. Make recovery observable. Never guess the feed contract.**
