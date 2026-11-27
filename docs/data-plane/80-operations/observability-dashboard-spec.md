# System Observability, Resource Monitoring & Operations Dashboard Specification

**Version:** `2.0.0`  
**Baseline Commit:** `46847cb3b095e5205a349fe4809b901332452cd8`  
**Architecture Policy:** Single-node, zero-bloat (`FastAPI + React/TS + NATS JetStream + SQL + Medallion Storage`); no external Prometheus/Grafana/Kafka/Elasticsearch required.

---

## 1. Step 1 — AS-IS Observability Gap Inventory

| Component | Confirmed Collected Signals (AS-IS) | Missing / Unreliable / Simulated Behavior | Resolution in Target Design |
|---|---|---|---|
| `backend/app/api/v1/system.py` | `/health` probes SQL + disk + broker; `/system/resources` returns RSS, CPU, host RAM, disk free, NATS lag | `/system/status` hardcodes `status="OPERATIONAL"` whenever DB `SELECT 1` succeeds; zero alert evaluation, zero history, zero reliability/recovery summary | Dynamic HealthAggregator (`HEALTHY` / `DEGRADED` / `CRITICAL` / `RECOVERING` / `STALE` / `UNAVAILABLE`) combining all dependencies |
| `backend/app/core/metrics.py` | Process RSS/CPU, host RAM/disk gauges, 10 storage layers | Event/freshness metrics lack `venue` & `market_type` labels; `_scan_storage_layers()` runs full `rglob("*")` every 5s TTL; missing `tmp` layer, reconnects, rate limits, ACK/NAK, commit failures | Bounded `venue, market_type` labels; incremental storage accounting + 60s background reconcile; bounded counters/histograms |
| `backend/app/api/v1/governance.py` | `/governance/checkpoints`, `/governance/catalog`, `/governance/retention/run` | `/governance/checkpoints` omits `venue`, `market_type`, `instrument_id`, `state_json` despite Phase 1 schema columns existing | Return complete multi-venue checkpoint fields + parsed `last_agg_trade_id` state |
| `backend/app/streaming/consumers.py` & `sync_service.py` | `ProcessedEvent`, `BatchLedger`, `DeadLetterEvent`, `SyncCheckpoint` tables exist | No unified reliability summary API exposing dedup ledger, batch commit states, commit failures, recovery/replay timestamps, orphan staging files, and rate-limit events | `ReliabilityMonitor` aggregating per-stream checkpoints, `ProcessedEvent`, `BatchLedger`, `DeadLetterEvent`, `SyncCheckpoint`, and staging/orphan audit |
| `frontend/src/views/SystemOperationsView.tsx` | 4 subtabs: `quality`, `explorer`, `pipelines`, `system` | Header hardcodes `Runtime: OPERATIONAL`; lacks unified Overview, Resource History charts, multi-venue Streaming metrics, Storage growth, Reliability/Recovery, and Alert Center | Unified Operations Center with 6 monitoring workspaces + access to existing DQ Lineage, Data Explorer, and Pipeline Observatory |
| `frontend/src/components/data-factory/StationInspector.tsx` | Displays per-station metrics on Data Factory | Hardcodes `ONLINE`, `10 Automated Rules`, `128 MB (Lite Capped)`, and fake latency fallbacks (`< 0.05 ms`, `~0.08 ms`, `< 0.1 ms`, `~0.3 ms`, `< 40 ms`) due to reading wrong field names (`last_duration_ms`, `bronze_disk_mb`) | Bind to actual field names (`last_ms`, `p95_ms`, `resources.measured.storage_mb.*`, `dqOverview`, `limits.duckdb_memory_limit`) with honest `—` / `UNAVAILABLE` / `STALE` badges |

---

## 2. Monitoring API Contracts (`/api/v1/monitoring/*` & Existing Endpoints)

1. **`GET /api/v1/monitoring/overview`**: Unified single-shot snapshot for Dashboard Overview, Streaming, Storage, Reliability, Alerts, and DQ summary (zero heavy disk scans on request path).
2. **`GET /api/v1/monitoring/history?minutes=60&limit=180&source=auto`**: Returns bounded time-series points (process RSS/CPU, host RAM/CPU, disk free/used %, per-layer storage MB, queue depth, broker lag, event throughput/s) from fast in-memory ring buffer or persistent `telemetry_samples` SQL table.
3. **`GET /api/v1/monitoring/reliability`**: Detailed multi-venue `StreamCheckpoint` rows, `SyncCheckpoint` gap status, `ProcessedEvent` dedup totals, `BatchLedger` counts (`PREPARED`, `COMMITTED`, `FAILED`, `ROLLED_BACK`, `INCOMPLETE`), active `LakeSnapshot`/`WarehouseSnapshot`, `DeadLetterEvent` quarantine breakdown, last commit & last recovery timestamps, and orphaned staging file inventory.
4. **`GET /api/v1/monitoring/alerts?severity=&category=`**: Current evaluated `INFO` / `WARNING` / `CRITICAL` alerts with `detected_at`, `component`, `venue`, `market_type`, `instrument_id`, `actual_value`, `threshold`, `probable_cause`, plus recent alert transition history.
5. **Upgraded Existing Endpoints (Backward Compatible):**
   - `GET /api/v1/system/status`: `status` derived from `HealthAggregator` instead of hardcoded `OPERATIONAL`; enriched checkpoint & reliability metadata.
   - `GET /api/v1/system/resources`: Adds `measured.host_cpu_percent`, `measured.host_ram_used_mb`, `measured.disk_total_gb`, `measured.disk_used_gb`, `measured.storage_mb.tmp`, `measured.storage_files`, `measured.telemetry_age_sec`, `measured.duckdb` stats (`memory_limit`, `threads`, `temp_mb`, `last_query_ms`), `streaming.broker_bytes`, `streaming.events_persisted`, `streaming.ack_count`, `streaming.nak_count`, `streaming.reconnect_count`, `streaming.rate_limit_count`, `streaming.throughput_eps`, `freshness`.
   - `GET /api/v1/governance/checkpoints`: Adds `venue`, `market_type`, `instrument_id`, `state`.

---

## 3. Operations Dashboard Information Architecture (6 Workspaces)

```mermaid
flowchart TB
    SO["SystemOperationsView (Unified Operations Center)\nGlobal Filters: venue | market_type | instrument | window | auto-refresh 5s/10s/manual"]
    SO --> W1["1. Overview\nHealth State Machine, Profile & Limits, Dependencies, Active Alerts, Freshness"]
    SO --> W2["2. Resources\nRSS vs Budget, Host CPU/RAM/Disk, DuckDB Engine, Worker Stats, History Charts"]
    SO --> W3["3. Streaming & Exchange\nPer-Venue/Market Table, Queue/Backpressure, NATS Stream/Lag/ACK/NAK, WS Clients & Throughput"]
    SO --> W4["4. Storage & Lakehouse\nBronze/Silver/Gold/SQL+WAL/NATS/Tmp Breakdown, Retention Caps, Storage Growth Rate + Data Explorer"]
    SO --> W5["5. Reliability & Recovery\nMulti-Venue Checkpoints, Persistent Dedup, Batch Manifest/Ledger, DLQ, Gaps & Orphan Files"]
    SO --> W6["6. Alerts & Data Quality\nAlert Center (INFO/WARN/CRIT + Cause) + 13 DQ Rules Pass Rate, Trends & Lineage"]
```

---

## 4. Step 3 — Work Plan (`WI-OBS-01` .. `WI-OBS-08`)

| Work Item | Scope & Target Modules | Dependencies | Acceptance Criteria |
|---|---|---|---|
| **`WI-OBS-01`** | **Docs, Contracts & Multi-Venue Metrics (`metrics.py`)**: Update docs & diagrams; add bounded `venue`/`market_type` labels + reconnect, rate-limit, ACK/NAK, commit failure, recovery, `host_cpu_percent`, `tmp` storage metrics; remove `OPERATIONAL` hardcode semantics. | None | Prometheus `/metrics` exports multi-venue labels cleanly without high-cardinality labels. |
| **`WI-OBS-02`** | **Collectors & Incremental Storage Accounting (`monitoring/` package + `duckdb_engine.py`)**: Build modular `StorageMonitor` (incremental writes + background reconcile every 60s), `ResourceCollector`, `StreamingMetricsCollector`, `ReliabilityMonitor`, `HealthAggregator`, and `AlertEvaluator`. | `WI-OBS-01` | Zero full-lake `rglob` scans inside HTTP handlers; storage layers, DuckDB usage, and worker state captured accurately. |
| **`WI-OBS-03`** | **Bounded Telemetry History & Retention (`TelemetrySample` SQL + Alembic + Ring Buffer + `runtime.py`)**: Add `TelemetrySample` ORM & Alembic migration, bounded in-memory ring buffer (`maxlen=360`), coarse SQL persistence (`60s`), and automatic cap/age pruning (`1,440` max rows). | `WI-OBS-02` | Overhead `< 1%` RSS delta in LITE profile; SQL telemetry bounded in row count & disk bytes. |
| **`WI-OBS-04`** | **Monitoring & Upgraded System/Governance APIs (`api/v1/monitoring.py`, `system.py`, `governance.py`, `schemas/system.py`)**: Expose `/monitoring/overview`, `/monitoring/history`, `/monitoring/reliability`, `/monitoring/alerts`; fix `/system/status` health aggregation & `/governance/checkpoints` multi-venue fields. | `WI-OBS-02`, `WI-OBS-03` | All response schemas strictly typed; unknown/stale/empty/zero states represented truthfully. |
| **`WI-OBS-05`** | **Instrument Runtime Sources (`binance_ws.py`, `hot_sources.py`, `sync_service.py`, `consumers.py`, `producer.py`)**: Emit multi-venue Prometheus labels, reconnects, HTTP 429 rate limits, consumer ACK/NAK, SQL commit failures, recovery counters, and incremental storage byte updates. | `WI-OBS-01`, `WI-OBS-02` | Per-venue throughput, lag, ACK/NAK, rate limits, and recovery events reflect live execution. |
| **`WI-OBS-06`** | **Operations Center Dashboard (`SystemOperationsView.tsx` + workspace components + `api.ts` + `types/index.ts`)**: Build 6 cohesive institutional dark-UI monitoring workspaces with filters (`venue`, `market_type`, `instrument`, timeframe/window), auto/manual refresh, SVG time-series charts, utilization bars, and Loading/Empty/Stale/Unavailable/Error states. | `WI-OBS-04` | No hardcoded `OPERATIONAL`/`ONLINE` or fake defaults; Data Explorer, DQ Lineage, and Pipeline Observatory remain cleanly accessible. |
| **`WI-OBS-07`** | **Fix `DataFactory3D`/`StationInspector.tsx` & `App.tsx`**: Eliminate hardcoded `ONLINE`, wrong field names (`last_duration_ms`, `bronze_disk_mb`), and fake latency fallbacks; sync top runtime status pill in `App.tsx` with real `HEALTHY`/`DEGRADED`/`CRITICAL`/`RECOVERING`/`STALE`/`UNAVAILABLE`. | `WI-OBS-04` | Clicking every station in Data Factory displays real telemetry or honest `—` / `UNAVAILABLE` / `STALE`. |
| **`WI-OBS-08`** | **Testing, Overhead Benchmark & Live Verification**: Unit/integration tests for HealthAggregator, AlertEvaluator, TelemetrySampler retention, multi-venue checkpoints & metrics, stale/unavailable contracts; measure RSS/CPU overhead; verify live deployment across normal, degraded, disconnect, restart & recovery flows. | `WI-OBS-01`..`07` | 100% pytest & `tsc && vite build` pass; live E2E endpoints verified under LITE profile with measured overhead report. |
