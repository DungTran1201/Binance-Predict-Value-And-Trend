# Phase 1 — Data Reliability & Data Correctness Specification & Plan

**Version:** `1.2.0`  
**Status:** `APPROVED_FOR_IMPLEMENTATION`  
**Scope:** Multi-Venue Canonical Contracts, Event Identity & Routing, Raw Bronze Provenance, Silver/SQL Isolation, Processing State Isolation, Persistent Dedup & Failure Recovery, and Data Quality Expansion.  
**Constraints:** Single-node architecture, NATS JetStream, and Medallion Lakehouse retained; no PySpark/Airflow; preserve existing historical data and API compatibility.

---

## 1. Step 1 — Root Cause Analysis (Codebase Evidence)

| # | Area | Confirmed Root Cause in Current Codebase | Impact |
|---|---|---|---|
| **RC-1** | **Canonical Contract & Currency Conflation** | `backend/app/streaming/normalizer.py` maps Coinbase `BTC-USD` -> `symbol="BTCUSDT"`, conflating USD and USDT. `backend/app/schemas/events.py` lacks `venue`, `market_type`, `instrument_id`, `base_asset`, `quote_asset`, `price_type`, and raw vendor payload provenance. | Cross-venue prices with different quote currencies (`USD` vs `USDT`) or price semantics (`mark` vs `last_trade` vs `mid`) collide under one symbol. |
| **RC-2** | **Event Identity & NATS Routing** | `event_id` in `normalizer.py` omits `venue` and `market_type` (e.g. `aggTrade:BTCUSDT:123`). `NatsJetStreamBroker._ensure_streams` (`broker.py:278`) only provisions `market.aggtrade.*` and `market.kline.>` on `MARKET_EVENTS`, omitting `market.markprice.>` and `market.ticker.>`. | Multi-venue events can collide in `Nats-Msg-Id` / dedup cache, and Futures/Coinbase subjects are not covered by JetStream stream filters. |
| **RC-3** | **Raw Bronze Provenance** | `MedallionStorageManager.write_bronze_batch` (`medallion.py:90`) hardcodes `source=binance` in object keys (`bronze/source=binance/stream=...`) and drops original vendor payload prior to NATS publish. | Non-Binance sources (Coinbase, Futures) are mislabeled under `source=binance` and raw vendor payloads cannot be audited or re-normalized. |
| **RC-4** | **Silver & SQL Isolation** | `write_silver_klines`, `write_silver_trades`, and `read_silver_klines_df` (`medallion.py:238,345,454`) hardcode `source=binance` and key by `(symbol, timeframe, open_time)`. `Kline` (`models/market.py:59`) enforces `uq_symbol_tf_opentime` without `venue`/`market_type`/`instrument_id`. | Same logical symbol on different venues/markets (e.g. `binance:spot:BTCUSDT` vs `binance:futures:BTCUSDT` or `coinbase:spot:BTC-USD`) overwrites or collides. |
| **RC-5** | **Processing State Isolation** | `MedallionStreamConsumer` (`consumers.py`) buffers by `(event_type, symbol)`, `StreamCheckpoint` (`models/governance.py:101`) keys by `(consumer_name, symbol, stream_type)`, and `IncrementalAnalyticsEngine` (`ml/incremental_analytics.py:422`) keys by `(symbol, timeframe)`. | Indicators, checkpoints, and DQ runs can mix state across venues or market types. |
| **RC-6** | **Reliability & Failure Recovery** | `BoundedDedupCache` is volatile (in-memory only, lost on restart). In `consumers.py:515-533`, `_write_files` deletes replaced Silver files (`cleanup_replaced=True`) *before* `db.commit()`; if SQL commit fails, old Silver files are gone and newly written files are orphaned without SQL tracking. | Restart redeliveries rely solely on NATS window; SQL failure after file write risks data loss or orphaned lake files. |
| **RC-7** | **Data Quality Rules** | `dq_rules.py` lacks validation for `venue`/`market_type`/`instrument_id`/`price_type` provenance, `quote_asset` validity, cross-source duplicate/missing checks, and ticker bid/ask/spread financial invariants. | Invalid or mis-attributed multi-venue events could pass Silver/Bronze checks undetected. |

---

## 2. Step 2 — Data Contract & Data Dictionary (`v1.2.0`)

### 2.1 Canonical Market Event Fields (`IFC-DP-001 v1.2.0`)
All events in `CanonicalMarketEvent` (`CanonicalAggTradeEvent`, `CanonicalKlineEvent`, `CanonicalMarkPriceEvent`, `CanonicalExchangeTickerEvent`) enforce:

| Field | Type | Allowed / Format | Semantic Definition |
|---|---|---|---|
| `schema_version` | `str` | `"1.2.0"` (backward compatible with `"1.0.0"`, `"1.1.0"`) | Schema contract version |
| `venue` | `str` | `"binance"`, `"coinbase"`, etc. (lowercase) | Executing exchange / venue |
| `market_type` | `Literal` | `"spot"`, `"perpetual_futures"`, `"futures"`, `"index"` | Market segment |
| `instrument_id` | `str` | Native exchange pair e.g. `"BTCUSDT"`, `"BTC-USD"`, `"BTCUSDT-PERP"` | Exact venue instrument identifier (never conflates `BTC-USD` with `BTCUSDT`) |
| `symbol` | `str` | Normalized uppercase alphanumeric or instrument key (`"BTCUSDT"`, `"BTCUSD"`) | Canonical base+quote symbol **preserving quote currency** (`BTC-USD` -> `BTCUSD`, NOT `BTCUSDT`) |
| `base_asset` | `str` | `"BTC"`, `"ETH"`, `"SOL"`, `"BNB"` | Base asset |
| `quote_asset` | `str` | `"USDT"`, `"USD"`, `"USDC"`, `"FDUSD"` | Quote currency (explicitly separated) |
| `price_type` | `Literal` | `"last_trade"`, `"ohlcv_close"`, `"mark"`, `"index"`, `"mid"`, `"spot_ticker"` | Financial meaning of price |
| `event_id` | `str` | `{venue}:{market_type}:{event_type}:{instrument_id}:{unique_key}` | Globally collision-free idempotency & dedup key |
| `source` | `str` | e.g. `"binance_ws"`, `"binance_futures_ws"`, `"coinbase_ws"`, `"binance_rest"` | Connector provenance |
| `raw_payload` | `Optional[Dict[str, Any]]` | Original vendor JSON frame (bounded) | Preserved for raw Bronze archival & deterministic replay |

### 2.2 NATS Subject & JetStream Stream Taxonomy (`IFC-DP-002 v1.2.0`)
- `MARKET_EVENTS` subjects: `market.>` (explicitly covering `market.aggtrade.>`, `market.kline.>`, `market.markprice.>`, `market.ticker.>`, while excluding `market.dlq.>` via separate stream priority/routing or explicit list `["market.aggtrade.>", "market.kline.>", "market.markprice.>", "market.ticker.>"]`).
- Canonical routing pattern:
  - `aggTrade`: `market.aggtrade.{venue}.{market_type}.{instrument_id}`
  - `kline`: `market.kline.{venue}.{market_type}.{timeframe}.{instrument_id}`
  - `markPrice`: `market.markprice.{venue}.{market_type}.{instrument_id}`
  - `exchangeTicker`: `market.ticker.{venue}.{market_type}.{instrument_id}`

### 2.3 Storage & SQL Multi-Venue Partitioning (`IFC-DP-005 v1.2.0`)
- **Bronze**: `bronze/venue={venue}/market={market_type}/stream={stream}/dt={YYYY-MM-DD}/instrument={instrument_id}/part-{ts}-{uuid8}.jsonl.zst`
- **Silver Klines**: `silver/venue={venue}/market={market_type}/event_type=klines/timeframe={tf}/dt={YYYY-MM-DD}/instrument={instrument_id}/part-{dt}-{uuid8}.parquet`
- **Silver Trades**: `silver/venue={venue}/market={market_type}/event_type=agg_trades/dt={YYYY-MM-DD}/instrument={instrument_id}/part-{dt}-{uuid8}.parquet`
- **SQL Constraints**:
  - `klines`: `venue`, `market_type`, `instrument_id`, `base_asset`, `quote_asset`, `price_type` columns added (safe defaults `venue='binance'`, `market_type='spot'` for legacy rows); unique key upgraded to `(venue, market_type, instrument_id, timeframe, open_time)`.
  - `sync_checkpoints`: `venue`, `market_type`, `instrument_id` added; unique key `(venue, market_type, instrument_id, timeframe)`.
  - `stream_checkpoints`: `venue`, `market_type`, `instrument_id` added; unique key `(consumer_name, venue, market_type, instrument_id, stream_type)`.
  - `processed_events` (NEW): Persistent SQL deduplication ledger `(event_id PK, venue, market_type, instrument_id, event_type, batch_id, created_at)` surviving restarts!

---

## 3. Step 2 — Architecture, Data Flow, Sequence & Storage Diagrams

### 3.1 Multi-Venue Data Flow Diagram
```mermaid
flowchart LR
    S1["Binance Spot WS\n(binance / spot / BTCUSDT)"] --> NRM["Canonical Normalizer v1.2\n(+ raw_payload + venue/quote/price_type)"]
    S2["Binance Futures WS/REST\n(binance / perpetual_futures / BTCUSDT)"] --> NRM
    S3["Coinbase WS\n(coinbase / spot / BTC-USD -> BTCUSD)"] --> NRM
    NRM -->|"market.<type>.<venue>.<market>.<inst>"| JS["NATS JetStream\n(MARKET_EVENTS)"]
    JS -->|"Durable Pull"| CON["MedallionStreamConsumer\n(Persistent Dedup + Two-Phase Flush)"]
    CON -->|"venue=.../market=.../instrument=..."| BRZ["Bronze Raw JSONL.zst\n(Full Vendor Provenance)"]
    CON -->|"venue=.../market=.../instrument=..."| SLV["Silver Parquet\n(Deferred Cleanup Post-Commit)"]
    CON -->|"Atomic SQL TX"| SQL["SQLite/PG\n(klines, processed_events, batch_ledger, checkpoints)"]
    CON -->|"Key: (venue, market_type, inst, tf)"| INC["IncrementalAnalyticsEngine"]
```

### 3.2 Failure-Safe Two-Phase Storage & SQL Commit Sequence
```mermaid
sequenceDiagram
    participant N as NATS JetStream
    participant C as MedallionStreamConsumer
    participant D as Persistent Dedup (SQL + LRU)
    participant L as Bronze/Silver Storage
    participant DB as Operational SQL DB

    N->>C: Pull batch (msgs 1..k)
    C->>D: Filter in-memory LRU + SQL processed_events
    C->>L: Write NEW Bronze & Silver files (cleanup_replaced=False!)
    Note over L: Old Silver files stay intact until SQL commits!
    C->>DB: Begin TX: Upsert Klines + Insert processed_events + BatchLedger + StreamCheckpoint + DQ
    alt SQL Commit Succeeds
        DB-->>C: COMMIT OK
        C->>L: Safe post-commit delete of superseded Silver files
        C->>D: Update in-memory LRU cache
        C->>N: msg.ack()
    else SQL Commit Fails
        DB-->>C: ROLLBACK
        C->>L: Rollback/remove newly staged orphan files (old files untouched!)
        C->>N: msg.nak() -> Safe redelivery / replay!
    end
```

### 3.3 Updated Multi-Venue Storage & Reliability ERD
```mermaid
erDiagram
    KLINES {
        int id PK
        string venue "UK"
        string market_type "UK"
        string instrument_id "UK"
        string symbol
        string base_asset
        string quote_asset
        string price_type
        string timeframe "UK"
        datetime open_time "UK"
        float close
        boolean is_closed
    }
    PROCESSED_EVENTS {
        string event_id PK
        string venue
        string market_type
        string instrument_id
        string event_type
        string batch_id
        datetime created_at
    }
    STREAM_CHECKPOINTS {
        string id PK
        string consumer_name "UK"
        string venue "UK"
        string market_type "UK"
        string instrument_id "UK"
        string stream_type "UK"
        bigint last_stream_seq
        bigint processed_count
    }
    BATCH_LEDGER {
        string batch_id PK
        string idempotency_key UK
        string status
        text staged_keys_json
        datetime committed_at
    }
```

---

## 4. Step 3 — Implementation Work Plan (`WI-P1-01` .. `WI-P1-07`)

| Work Item | Scope & Files | Dependencies | Acceptance Criteria |
|---|---|---|---|
| **WI-P1-01** | **Canonical Contract v1.2**: Add `venue`, `market_type`, `instrument_id`, `base_asset`, `quote_asset`, `price_type`, `raw_payload` in `backend/app/schemas/events.py`; fix `normalizer.py` (no USD->USDT conflation, collision-free `event_id`, venue-qualified NATS subjects); preserve `raw_payload` in `binance_ws.py` & `hot_sources.py`. | None | Coinbase `BTC-USD` resolves to `quote_asset="USD"`, `symbol="BTCUSD"`, `instrument_id="BTC-USD"`, distinct from Binance `BTCUSDT` (`USDT`). |
| **WI-P1-02** | **Broker Subject Coverage**: Update `NatsJetStreamBroker._ensure_streams` (`broker.py`) to include `market.markprice.>` and `market.ticker.>`. | WI-P1-01 | Live JetStream accepts and persists all 4 canonical stream families. |
| **WI-P1-03** | **Bronze & Silver Multi-Venue Partitioning + Schemas**: Update `lake_schemas.py` & `medallion.py` (`write_bronze_batch`, `write_silver_klines`, `write_silver_trades`, `read_silver_klines_df`) to partition by `venue=.../market=.../instrument=...` (never hardcoded `source=binance`), preserve `raw_payload`, and support deferred `cleanup_replaced`. | WI-P1-01 | Writing `coinbase/spot/BTC-USD` and `binance/spot/BTCUSDT` creates isolated partitions and Parquet rows with zero overwrite. |
| **WI-P1-04** | **SQL Schema & Alembic Migration**: Add multi-venue columns & composite unique keys to `Kline`, `SyncCheckpoint`, `StreamCheckpoint`, and add `ProcessedEvent` table (`models/market.py`, `models/governance.py`, new Alembic revision). | WI-P1-01 | `alembic upgrade head` & `downgrade -1` succeed cleanly; existing historical rows migrate safely with `binance`/`spot` defaults. |
| **WI-P1-05** | **Consumer Reliability, Persistent Dedup & Failure Recovery**: Update `consumers.py` to key buffers/checkpoints by `(venue, market_type, instrument_id)`, check/persist `ProcessedEvent`, defer old Silver file deletion until *after* SQL commit, clean up staged orphan files if SQL fails, and expose `replay_dlq_events` / `reconcile_failed_batch` recovery. | WI-P1-02, WI-P1-03, WI-P1-04 | Simulated SQL failure after file write cleans up staged files, leaves old files intact, and replays cleanly on redelivery with zero duplicates across restart. |
| **WI-P1-06** | **Analytics & Data Quality Rules**: Key `IncrementalAnalyticsEngine` by `(venue, market_type, instrument_id, timeframe)` (backward-compatible default `"binance"`, `"spot"`); add multi-venue provenance, quote currency, duplicate, completeness & financial validity checks in `dq_rules.py` & `data_quality_service.py`. | WI-P1-01 | Coinbase & Binance state never mix in `IncrementalAnalyticsEngine`; DQ rules flag missing provenance, quote mismatch, duplicates, and invalid ticker spreads. |
| **WI-P1-07** | **Verification & Acceptance**: Write comprehensive tests (`tests/test_phase1_reliability.py`), run full `pytest` & `frontend` build, deploy live, verify all 3 hot sources on `http://127.0.0.1:8000`, and write acceptance report. | WI-P1-01..06 | 100% pytest pass, 0 TS errors, live E2E multi-venue verification passes. |
