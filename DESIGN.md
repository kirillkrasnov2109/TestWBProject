# Design Document — trend-service

## 1. Problem Statement

The marketplace homepage needs a **«Сейчас ищут»** (Trending Now) widget that shows the top-N most popular search queries from the last 5 minutes. Requirements from the product team:

- Real-time: the widget must reflect changes within seconds, not minutes.
- High read throughput: the widget appears on every page load; reads outpace writes by 10–50×.
- Dynamic stop-list: marketing can hide queries without a service restart.
- Anti-abuse: bot or competitor query spam must not corrupt the trending top.
- At-least-once delivery: the upstream search service writes to Kafka; the consumer may restart.

---

## 2. Functional Requirements

| # | Requirement |
|---|---|
| FR-1 | Consume a stream of raw search events from Kafka topic `search.events.raw`. |
| FR-2 | Return the Top-N distinct search queries by popularity over the last 5 minutes. |
| FR-3 | Support a dynamic stop-list: queries matching any active rule must be excluded from the trending top without a service restart. |
| FR-4 | Suppress bot-driven query spikes from the trending top via per-actor score capping and an anomaly filter. |
| FR-5 | Persist cold-storage copies of raw and classified events to MongoDB for audit and analytics. |
| FR-6 | Expose Prometheus metrics for all subsystems. |
| FR-7 | Expose readiness and liveness probes for orchestration. |

---

## 3. Non-Functional Requirements

| # | Requirement | Target |
|---|---|---|
| NFR-1 | Read latency (GET /v1/trends) p95 | < 50 ms |
| NFR-2 | Read latency (GET /v1/trends) p99 | < 100 ms |
| NFR-3 | Event-to-top freshness p95 | < `SNAPSHOT_INTERVAL` + 3 s |
| NFR-4 | Throughput (reads) | 10–50× ingestion rate |
| NFR-5 | Hot window memory | Bounded: O(unique_queries × window_buckets) |
| NFR-6 | No managed cloud services | Self-hosted stack only |

---

## 4. Architecture

```
Search service
      │  JSON over Kafka topic: search.events.raw
      ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│  Consumer (kafka-go, manual offset commit)                                   │
│                                                                              │
│  For each message:                                                           │
│    1. JSON decode → SearchEventRaw                                           │
│    2. Validate (event_id, occurred_at, query, actor identity)                │
│    3. InsertRaw → MongoDB raw_search_logs  (idempotent _id=event_id)        │
│    4. Classify  → SearchEventClassified (ExactKey, ActorKey, Category)      │
│    5. InsertClassified → MongoDB classified_search_logs                     │
│    6. AddEvent  → Aggregator (hot window)                                   │
│    7. Commit Kafka offset                                                    │
│                                                                              │
│  On MongoDB error: do NOT commit → message re-delivered (at-least-once)     │
│  On classifier nil: commit and skip (permanent failure, bad query)          │
└─────────────────────────────┬────────────────────────────────────────────────┘
                              │
                              ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│  Aggregator  (300 × 1s ring buffer)                                          │
│                                                                              │
│  rawTotals    map[exact_key]int64                                            │
│  actorContrib map[exact_key]map[actor_key]int64                              │
│  dedupSet     map[event_id]struct{}                                          │
│  topSnap      atomic.Pointer[TrendSnapshot]                                  │
└──────────────────────────┬───────────────────────────────────────────────────┘
                           │ every SNAPSHOT_INTERVAL
                           ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│  Snapshot Builder (goroutine in app.go)                                      │
│                                                                              │
│  1. BuildSnapshot:                                                           │
│       • Expire stale buckets                                                 │
│       • Copy totals under Mutex                                              │
│       • Cap each actor's contribution at ACTOR_QUERY_LIMIT                  │
│       • Exclude stop-listed keys                                             │
│       • Apply anomaly filter (raw/unique_actors > threshold → suppress)     │
│       • Sort by score desc, lexicographic tie-break                         │
│       • Truncate to TOP_K                                                    │
│  2. SaveSnapshot → MongoDB trend_snapshots                                   │
│  3. On success: Aggregator.LoadSnapshot → atomic.Pointer.Store()            │
│  4. On error:   keep previous snapshot (degraded mode)                       │
└──────────────────────────┬───────────────────────────────────────────────────┘
                           │ atomic.Pointer.Load()
                           ▼
                  GET /v1/trends  →  JSON encode  →  client
```

### Package responsibilities

| Package | Responsibility |
|---|---|
| `model` | Shared types (SearchEventRaw, SearchEventClassified, TrendSnapshot, StopListRule). No logic, no internal imports. |
| `config` | Env-var loading with typed defaults. |
| `normalize` | Canonical query form: lowercase + collapse whitespace + ё→е + NFC + max 128 runes. |
| `classify` | ExactKey, LemmaKey, ActorKey derivation + category stub. |
| `aggregator` | 300-bucket ring, running totals, dedupSet, atomic snapshot pointer, BuildSnapshot, QueryStats. |
| `stoplist` | Matcher (hot RWMap + token/phrase/regex index), Service (coords matcher ↔ PostgreSQL repo). |
| `storage` | MongoDB repositories (raw, classified, snapshots), PostgreSQL stop-list + audit. |
| `consumer` | kafka-go reader wrapper; per-message Pipeline; manual offset commits. |
| `metrics` | promauto-registered Prometheus counters/histograms/gauges for all subsystems. |
| `httpapi` | chi router; handlers for /v1/trends, /v1/queries/stats, /v1/stop-list, /live, /ready, /metrics. |
| `app` | Composition root: wires all packages, owns goroutine lifecycle, registers GaugeFunc metrics. |

---

## 5. Hot and Cold Storage

### Hot storage — Aggregator

The Aggregator lives entirely in process memory. It must be fast enough for both the write path (Kafka throughput) and the read path (GET /v1/trends at 10–50× ingestion rate).

**Key invariants:**
- `rawTotals[key]` = sum of all raw_counts across all live buckets for `key`.
- `actorContrib[key][actor]` = sum of that actor's events across live buckets.
- On bucket eviction (`advance()`), its data is subtracted from both maps and its event IDs removed from `dedupSet`. This keeps totals always current without a full recompute.
- `topSnap` is updated only after a successful MongoDB persist (degraded mode: keep previous snapshot on error).

### Cold storage — MongoDB

Three collections, none on the read path of GET /v1/trends:

| Collection | Purpose | Retention |
|---|---|---|
| `raw_search_logs` | Audit trail of all raw events. Unique index on `_id=event_id`. | TTL 7 days |
| `classified_search_logs` | Classified events for analytics. | TTL 30 days |
| `trend_snapshots` | Historical snapshots. Used for warm-restart seeding. | Indefinite |

MongoDB writes are **synchronous within the pipeline** — if MongoDB is down, the Kafka offset is not committed and the message is retried. This is deliberate: we prefer backpressure over silent data loss in cold storage.

### Control plane — PostgreSQL

Single table `stop_list_rules` with soft-delete (`deleted_at TIMESTAMPTZ NULL`) and an `audit_log` table. PostgreSQL is the source of truth for stop-list rules; the in-memory Matcher is a read cache populated at startup and updated on every API mutation.

---

## 6. Why GET /v1/trends Reads Only RAM

The critical design choice. The read path is:

```go
snap := agg.GetSnapshot()   // atomic.Pointer.Load() — ~0.26 ns
items := snap.Items[:limit] // slice header copy
json.Encode(w, response)    // O(limit) allocation
```

There is no mutex, no database query, no computation. The pre-built snapshot is stored as an `atomic.Pointer[TrendSnapshot]` — a lock-free single-word CAS operation. This means:

- **GET /v1/trends throughput scales linearly with CPU cores.** Multiple goroutines read concurrently with zero contention.
- **GET /v1/trends latency is dominated by JSON serialization**, not any infrastructure.
- **Benchmark result:** `BenchmarkGetSnapshot 0.26 ns/op, 0 allocs` — the atomic load is essentially free. Total request latency (including JSON) is in the low microseconds on localhost.

The cost: the snapshot is stale by up to `SNAPSHOT_INTERVAL`. For a trending widget, staleness of 10–30 seconds is imperceptible to users.

---

## 7. Why MongoDB Is Cold Storage, Not the Classifier Engine

An alternative design would query MongoDB for trend counts on each GET /v1/trends request. This was rejected because:

1. **Latency**: MongoDB aggregation pipeline for 5 minutes of events would take 5–50 ms even with indexes — failing NFR-1/NFR-2.
2. **Throughput**: At 10–50× reads/writes, MongoDB would become the bottleneck even with replicas.
3. **Separation of concerns**: Cold storage is for audit and analytics. It can accept some latency and even temporary unavailability (degraded mode). The hot window cannot.

MongoDB's role: durable audit log that survives service restarts, supports analytics queries, and enables snapshot seeding on warm restart.

---

## 8. Snapshot Design

### Why pre-build the snapshot?

Instead of computing Top-K on each GET /v1/trends, a background goroutine builds and atomically swaps the snapshot every `SNAPSHOT_INTERVAL`. This decouples:

- **Write throughput**: AddEvent is a mutex-protected map increment (~785 ns/op).
- **Read throughput**: GetSnapshot is a single atomic load (~0.26 ns/op).
- **Computation**: BuildSnapshot (sort + filter for 1000 unique queries) takes ~1.25 ms — acceptable at 10 s intervals, invisible to readers.

### Snapshot content

```go
type TrendSnapshot struct {
    SnapshotID        string      // unique ID for tracing
    GeneratedAt       time.Time   // wall clock at build time
    WindowFrom/To     time.Time   // exact window boundaries
    WindowSec         int         // configured window length
    MatchMode         string      // "exact" (token/lemma planned)
    ClassifierVersion string      // rule-set version for audit
    StopListVersion   int64       // monotonic mutation counter
    AntiAbuseVersion  string      // parameters for audit
    Items             []TrendItem // pre-sorted, pre-ranked
}
```

The version fields allow correlating a snapshot with the exact stop-list and classifier state that produced it — important for debugging "why did query X disappear from the top?"

### Degraded mode

If MongoDB `SaveSnapshot` fails, the previous snapshot remains in `topSnap`. The service continues serving the last known-good state rather than returning an error. The `trend_snapshot_persist_errors_total` counter alerts on this condition.

---

## 9. Anti-Abuse Logic

Two independent layers, applied at different stages:

### Layer 1 — Per-actor score capping (in Aggregator.BuildSnapshot)

Each actor's contribution to a query's score is capped at `ACTOR_QUERY_LIMIT`:
```
score(query) = Σ min(actor_count, ACTOR_QUERY_LIMIT)
```

This does NOT suppress the query from the top — it just limits how much a single source can inflate the score. A legitimate query with 1000 organic users each searching once scores `1000`. A bot with one actor searching 10000 times scores `ACTOR_QUERY_LIMIT`.

`raw_count` is always uncapped and available for analytics.

### Layer 2 — Anomaly threshold (in Aggregator.BuildSnapshot)

```
if raw_count / unique_actors > AnomalyThreshold → suppress from snapshot
```

Default threshold: 50. This catches coordinated abuse from a small cluster of actors (e.g., 5 actors × 1000 events each → ratio = 1000 > 50 → suppressed).

Organic viral trends (e.g., a celebrity wearing a brand): many unique actors each searching a few times → ratio stays low → NOT suppressed.

**Risk of false positive:** a very niche query organically searched many times by the same small set of super-fans. The threshold (50) is intentionally high to minimize this. It is configurable.

### Why not hard-block at ingestion?

Hard-blocking at the consumer level would mean the raw_count in MongoDB doesn't reflect the true volume — losing analytics signal. By capping at score-computation time, we preserve full audit trail while protecting the trending top.

---

## 10. Recovery After Restart

### Hot window

The in-memory ring buffer is lost on restart. Recovery options:

**Option A (implemented):** On startup, load the last persisted snapshot from MongoDB into `topSnap`. The widget shows the last known-good top until the first BuildSnapshot cycle completes. With `SNAPSHOT_INTERVAL=10s`, the widget is accurate again within 10 seconds.

**Option B (not implemented):** Replay the last 5 minutes of `classified_search_logs` from MongoDB to reconstruct the hot window. This gives an accurate count immediately but adds startup latency. Trade-off: complexity vs. accuracy of the first few seconds.

### Stop-list

PostgreSQL is the source of truth. On startup, `stopListSvc.LoadCache()` re-seeds the in-memory Matcher. No data loss on restart.

### Kafka offsets

Consumer group offsets are committed only after successful processing. On restart, the consumer re-reads from the last committed offset. Idempotent processing handles duplicate delivery:
- MongoDB: unique `_id = event_id` index silently ignores duplicates.
- Aggregator: `dedupSet` ignores duplicate event IDs within the window.

---

## 11. Failure Modes

| Component | Failure | Behaviour |
|---|---|---|
| **Kafka down** | Consumer cannot fetch | Retries with backoff. GET /v1/trends serves stale snapshot. |
| **MongoDB write down** | Pipeline step 3 or 5 fails | Kafka offset not committed. Message retried. Consumer lag grows. |
| **MongoDB snapshot persist down** | BuildSnapshot.SaveSnapshot fails | Degraded mode: previous snapshot kept. Alert via `trend_snapshot_persist_errors_total`. |
| **PostgreSQL down at startup** | LoadCache fails | Service starts with empty stop-list and logs a warning. Continues serving. |
| **PostgreSQL down during API** | stop-list mutation fails | 500 returned. In-memory Matcher unchanged. |
| **Service restart** | Hot window lost | Widget serves last persisted snapshot for up to `SNAPSHOT_INTERVAL`. |
| **OOM / process crash** | All in-memory state lost | Same as restart. MongoDB retains audit history. |

---

## 12. Future Improvements

| # | Improvement | Rationale |
|---|---|---|
| 1 | **Token/lemma match mode** | `GET /v1/trends?match=lemma` groups morphological variants (`кроссовки` / `кроссовок`). Requires a real lemmatizer (currently stub). |
| 2 | **Window replay on startup** | Reconstruct hot window from MongoDB `classified_search_logs` on start → accurate top from second 0. |
| 3 | **Horizontal scaling** | Replace in-process Aggregator with Redis HyperLogLog (unique_actors) + sorted set (score). Enables multi-instance deployment. |
| 4 | **Configurable anomaly threshold per query** | Some queries have legitimately high per-actor repetition (e.g., price-watch bots for a user's saved search). A per-query override table would reduce false positives. |
| 5 | **Grafana dashboard** | Pre-built dashboard JSON for operational observability. |
| 6 | **gRPC API** | Lower overhead for internal service-to-service calls vs JSON/HTTP. |
| 7 | **Partitioned Kafka consumer group** | Multiple consumer instances each owning a subset of partitions, with a Redis merge layer. Scales ingestion throughput. |
| 8 | **Real-time stop-list Kafka events** | Publish stop-list mutations to a Kafka topic so all consumer instances update their in-memory cache simultaneously. |
