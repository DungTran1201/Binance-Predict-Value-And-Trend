# Monitoring, Observability & Alerting Specification

**Document ID:** `DP-SPEC-802`  
**Version:** `2.0.0`  
**Status:** `APPROVED_PHASE_2_OBSERVABILITY`  
**Owners:** `@sre`, `@data-platform`, `@backend`, `@frontend`, `@qa`  
**Satisfies:** `REQ-DP-OBS-01`, `REQ-DP-OBS-02`, `REQ-DP-OBS-03`, `IFC-DP-010`, `Phase 2 Operations Dashboard`

---

## 1. System Health State Machine & Dependency Aggregation

Overall system health is computed strictly from live dependency probes and threshold evaluation — **never** hardcoded as `OPERATIONAL` or `ONLINE`.

### 1.1 Valid States
| State | Meaning | Trigger Condition |
|---|---|---|
| **`HEALTHY`** | All critical dependencies & pipelines normal | DB reachable, broker connected (when streaming enabled), active sources connected & fresh, no critical alerts, zero stale workers |
| **`RECOVERING`** | Active reconnect, gap-heal backfill, or DLQ replay in progress | Reconnect/backfill/replay active or `SyncCheckpoint` currently healing while DB is healthy |
| **`DEGRADED`** | Partial capacity, warning thresholds, backpressure, or single-source outage | Disk/RAM/Budget warning threshold breached, high consumer lag, active backpressure, DLQ growth, DQ failure, or >=1 hot source disconnected |
| **`STALE`** | Telemetry or active stream ingestion has stopped advancing beyond SLA | Latest closed event/kline exceeds freshness SLA threshold or worker heartbeats aged `> 15s` in decoupled mode |
| **`CRITICAL`** | Severe failure or imminent resource exhaustion impacting correctness | DB unreachable, broker down with streaming enabled, disk `< 2 GB` or `>= 95%`, process RSS `>= 95%` budget, host RAM critical, or repeated SQL commit failure |
| **`UNAVAILABLE`** | Telemetry source unreachable / disabled / never initialized | Streaming disabled in config/testing or API telemetry endpoint unreachable from client |

### 1.2 Health Aggregation Flow
```mermaid
flowchart TD
    Probes["Dependency Probes & Collectors"] --> DB["Database Probe (SELECT 1 + Size/WAL + Commit Failures)"]
    Probes --> NATS["Broker Probe (NATS JetStream Stream + Consumers + DLQ)"]
    Probes --> Src["Multi-Venue Sources (Binance Spot, Futures, Coinbase)"]
    Probes --> Res["Resource Collector (Process RSS/CPU, Host RAM/CPU, Disk)"]
    Probes --> Stg["Storage Monitor (Incremental Accounting + Background Sync)"]
    Probes --> Rel["Reliability Monitor (Checkpoints, Dedup, BatchLedger, Gaps, Orphans)"]
    Probes --> DQ["Data Quality Monitor (13 Rules, Pass Rate, Freshness)"]

    DB & NATS & Src & Res & Stg & Rel & DQ --> AE["Alert Evaluator (INFO / WARNING / CRITICAL)"]
    AE --> HA["Health Aggregator"]
    HA -->|"DB Down / Broker Down / Critical Resource"| CRIT["CRITICAL"]
    HA -->|"Gap Heal / Replay / Reconnect Active"| REC["RECOVERING"]
    HA -->|"Lag / Backpressure / DQ Fail / Source Down / Warning Resource"| DEG["DEGRADED"]
    HA -->|"Stream Freshness Breach / Heartbeat Aged"| STALE["STALE"]
    HA -->|"All Checks Nominal"| OK["HEALTHY"]
```

---

## 2. Backend Monitoring Architecture & Telemetry Lifecycle

```mermaid
flowchart LR
    subgraph Collectors["Modular Collectors (Zero Heavy Scans on API Path)"]
        RC["ResourceCollector\n(psutil RSS, Process/Host CPU, Host RAM, Disk, DuckDB limits/tmp)"]
        SM["StorageMonitor\n(Incremental File Accounting + Background Reconcile)"]
        SMC["StreamingMetricsCollector\n(Per-Venue/Market Sources, Producer Queue, Broker Lag/ACK/NAK)"]
        RM["ReliabilityMonitor\n(Checkpoints, ProcessedEvent Dedup, BatchLedger, DLQ, Gaps, Orphans)"]
        DQM["DataQualityMonitor\n(13 Rules Pass/Fail, Trend, Freshness per Instrument)"]
    end

    RC & SM & SMC & RM & DQM --> AE["AlertEvaluator\n(Cooldown + Cause + Threshold)"]
    Collectors & AE --> RB["Bounded Ring Buffer\n(In-Memory Deque <= 360 samples)"]
    Collectors & AE --> TS["TelemetrySampler\n(Maintenance Loop: Downsampled SQL TelemetrySample <= 1,440 rows)"]
    RB & TS --> API["Monitoring Snapshot & History APIs (/api/v1/monitoring/* + /api/v1/system/* + /metrics)"]
    API --> UI["SystemOperationsView (6 Workspaces)"]
```

### Resource Protection Policy
1. **API Read Path = Cache/Snapshot Only:** `/api/v1/monitoring/*`, `/api/v1/system/resources`, and `/metrics` NEVER perform synchronous `rglob("*")` full Data Lake scans.
2. **Incremental Storage Accounting:** Bronze/Silver/Gold/DLQ writes & deletes update an in-memory per-layer accounting ledger (`bytes`, `file_count`) in $O(1)$; background filesystem reconciliation runs off-event-loop (`asyncio.to_thread`) on a coarse interval (60s–120s).
3. **Bounded History Retention:**
   - **In-memory Ring Buffer:** Fixed `deque(maxlen=360)` (~30–60 min at 5–10s sampling; < 400 KB RAM).
   - **Persistent SQL (`telemetry_samples`):** Sampled at configurable interval (`60s` default in `LITE`/`STANDARD`), capped at max rows (`1,440` rows = 24h) and retention age, pruned automatically inside maintenance loop.

---

## 3. Multi-Venue Prometheus Metrics Catalog (`/metrics`)

High-cardinality identifiers (`event_id`, `batch_id`, `raw_payload`) are **strictly prohibited** as Prometheus labels. Bounded dimensions `venue`, `market_type`, `instrument_id`/`symbol`, `stream`, `layer`, `rule_id`, `reason` are enforced.

| Metric Name | Type | Labels | Description |
|---|---|---|---|
| `platform_events_received_total` | Counter | `venue, market_type, stream, symbol` | Events received from external venue connectors |
| `platform_events_published_total` | Counter | `venue, market_type, stream, symbol` | Canonical events published to broker |
| `platform_events_consumed_total` | Counter | `consumer, venue, market_type, symbol` | Events consumed by stream workers |
| `platform_events_persisted_total` | Counter | `layer, venue, market_type, symbol` | Records written to Bronze, Silver, Gold, or SQL |
| `platform_dlq_events_total` | Counter | `venue, market_type, stream, symbol, reason` | Events routed to Dead-Letter Queue |
| `platform_reconnects_total` | Counter | `venue, source` | Connector websocket/feed reconnections |
| `platform_rate_limits_total` | Counter | `venue, endpoint` | HTTP 429 / exchange rate-limit backoffs observed |
| `platform_broker_acks_total` | Counter | `consumer, status` | Broker message acknowledgments (`ack`, `nak`, `term`) |
| `platform_recovery_events_total` | Counter | `operation, status` | Gap-heal backfill, DLQ replay, and batch rollback counts |
| `platform_sql_commit_failures_total` | Counter | `component` | Failed SQL transaction commits (guarded by file rollback) |
| `platform_backpressure_events_total` | Counter | `stage` | Bounded queue high-watermark activations |
| `platform_processing_failures_total` | Counter | `stage` | Processing failures by stage |
| `platform_stage_failures_total` | Counter | `process, stage` | Categorized role + stage failures |
| `platform_dq_failures_total` | Counter | `rule_id, symbol` | Data quality rule violations |
| `platform_data_gaps_detected_total` | Counter | `symbol, timeframe` | Time-series gaps detected |
| `platform_queue_depth` | Gauge | `queue` | Current bounded queue depth |
| `platform_consumer_lag_msgs` | Gauge | `stream, consumer` | Pending + unacked JetStream consumer lag |
| `platform_data_freshness_seconds` | Gauge | `venue, market_type, symbol, stream` | Age since latest ingested/processed event |
| `platform_active_data_freshness_seconds` | Gauge | `symbol, timeframe` | Age since latest closed kline |
| `platform_process_rss_bytes` | Gauge | *(none)* | Process Resident Set Size |
| `platform_process_cpu_percent` | Gauge | *(none)* | Process CPU utilization % |
| `platform_host_cpu_percent` | Gauge | *(none)* | Host CPU utilization % |
| `platform_host_ram_available_bytes` | Gauge | *(none)* | Host physical available RAM |
| `platform_host_ram_used_percent` | Gauge | *(none)* | Host physical RAM usage % |
| `platform_host_disk_free_bytes` | Gauge | *(none)* | Disk free bytes on data volume |
| `platform_host_disk_used_percent` | Gauge | *(none)* | Disk usage % on data volume |
| `platform_storage_bytes` | Gauge | `layer` | Bytes per layer (`bronze`, `silver`, `gold`, `nats`, `dlq`, `models`, `checkpoints`, `warehouse`, `metadata_db`, `metadata_wal`, `tmp`) |
| `platform_warehouse_query_latency_seconds` | Histogram | *(none)* | DuckDB columnar query duration |
| `platform_processing_latency_seconds` | Histogram | `stage` | Pipeline stage latency distribution |
| `platform_batch_write_latency_seconds` | Histogram | `layer` | Bronze/Silver micro-batch persistence duration |

---

## 4. Standardized Alert Rules (`INFO` / `WARNING` / `CRITICAL`)

Every evaluated alert carries: `alert_id`, `severity` (`INFO` | `WARNING` | `CRITICAL`), `component`, `category`, `title`, `detected_at`, `venue`, `market_type`, `instrument_id`, `actual_value`, `threshold`, `probable_cause`, and `status`.

| Alert ID | Category | Condition | Severity Thresholds |
|---|---|---|---|
| `ALT-DB-01` | `database` | SQL connectivity probe fails or commit failure rate rises | `CRITICAL`: `SELECT 1` fails or commit failures > 0 |
| `ALT-BRK-01` | `streaming` | Message broker disconnected while streaming enabled | `CRITICAL` if disconnected |
| `ALT-SRC-01` | `streaming` | Hot source disconnected (`binance_ws`, `binance_futures_ws`, `coinbase_ws`) or malformed spike | `WARNING`: 1 source down/reconnecting or malformed > 0; `CRITICAL`: all sources disconnected |
| `ALT-QUE-01` | `streaming` | Bounded queue occupancy high or backpressure active | `WARNING`: `>= 70%` or backpressure active; `CRITICAL`: `>= 90%` |
| `ALT-LAG-01` | `streaming` | NATS consumer lag (`num_pending + num_ack_pending`) elevated | `WARNING`: `> 500`; `CRITICAL`: `> 2000` |
| `ALT-FRE-01` | `streaming` | Event stream freshness stale per active source/instrument | `WARNING`: `> 60s` (`1m` > 120s); `CRITICAL`: `> 300s` |
| `ALT-MEM-01` | `resource` | Process RSS exceeds profile memory budget % | `WARNING`: `>= 80%`; `CRITICAL`: `>= 95%` |
| `ALT-RAM-01` | `resource` | Host available RAM low or used % high | `WARNING`: `< 1024 MB` or `>= 85%`; `CRITICAL`: `< 512 MB` or `>= 95%` |
| `ALT-CPU-01` | `resource` | Host/Process CPU saturated | `WARNING`: host CPU `>= 85%`; `CRITICAL`: `>= 95%` |
| `ALT-DSK-01` | `resource` | Disk free headroom low or utilization high | `WARNING`: `< 10 GB` or `>= 85%`; `CRITICAL`: `< 2 GB` or `>= 95%` |
| `ALT-STG-01` | `storage` | Medallion layer exceeds profile retention ceiling (`retention_*_max_mb`) | `WARNING`: `>= 85%` of cap; `CRITICAL`: `>= 100%` |
| `ALT-REL-01` | `recovery` | Quarantined DLQ events, FAILED/INCOMPLETE batches, unhealed gaps, or orphaned staging files | `INFO`: DLQ replay / backfill active; `WARNING`: DLQ quarantined >= 1 or gaps > 0 or orphans > 0; `CRITICAL`: failed batch commits > 0 |
| `ALT-DQ-01` | `data_quality` | Latest DQ run status `WARNING` or `FAILED` | `WARNING`: DQ `WARNING`; `CRITICAL`: DQ `FAILED` |
