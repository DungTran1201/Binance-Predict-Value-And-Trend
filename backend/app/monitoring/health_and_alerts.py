"""Alert classification & threshold evaluation plus deterministic Health State Aggregator."""

from collections import deque
from datetime import datetime, timezone
import threading
from typing import Any, Deque, Dict, List, Optional

from backend.app.core.config import settings


def _make_alert(
    *,
    alert_id: str,
    severity: str,
    category: str,
    component: str,
    title: str,
    actual_value: str,
    threshold: str,
    probable_cause: str,
    venue: Optional[str] = None,
    market_type: Optional[str] = None,
    instrument_id: Optional[str] = None,
    detected_at: Optional[str] = None,
) -> Dict[str, Any]:
    return {
        "alert_id": alert_id,
        "severity": severity,  # INFO | WARNING | CRITICAL
        "category": category,
        "component": component,
        "title": title,
        "venue": venue,
        "market_type": market_type,
        "instrument_id": instrument_id,
        "actual_value": actual_value,
        "threshold": threshold,
        "probable_cause": probable_cause,
        "status": "ACTIVE",
        "detected_at": detected_at or datetime.now(timezone.utc).isoformat(),
    }


class AlertEvaluator:
    """Evaluates live metrics against configured profile thresholds and maintains bounded incident history."""

    def __init__(self, history_maxlen: int = 200):
        self._lock = threading.Lock()
        self._recent_history: Deque[Dict[str, Any]] = deque(maxlen=history_maxlen)
        self._active_ids: Dict[str, str] = {}

    def clear(self) -> None:
        with self._lock:
            self._recent_history.clear()
            self._active_ids.clear()

    def evaluate(
        self,
        *,
        db_connected: bool,
        resources: Dict[str, Any],
        streaming: Dict[str, Any],
        storage: Dict[str, Any],
        reliability: Dict[str, Any],
        dq_overview: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        now_iso = datetime.now(timezone.utc).isoformat()
        alerts: List[Dict[str, Any]] = []

        # 1. Database Connectivity & SQL Commit Failures
        if not db_connected:
            alerts.append(_make_alert(
                alert_id="ALT-DB-01",
                severity="CRITICAL",
                category="database",
                component="operational_sql",
                title="Operational SQL database unreachable",
                actual_value="DISCONNECTED",
                threshold="SELECT 1 OK",
                probable_cause="SQLite lock corruption, unavailable PostgreSQL host, or file permission error",
                detected_at=now_iso,
            ))

        commit_fails = int(reliability.get("batches", {}).get("commit_failure_count", 0))
        if commit_fails > 0:
            alerts.append(_make_alert(
                alert_id="ALT-DB-02",
                severity="CRITICAL",
                category="database",
                component="microbatch_commit",
                title="SQL commit failures recorded with file rollback",
                actual_value=str(commit_fails),
                threshold="0 failures",
                probable_cause="Database constraint conflict, transient write contention, or I/O timeout",
                detected_at=now_iso,
            ))

        # 2. Broker & Hot Source Connectivity (only when streaming enabled & not testing)
        broker = streaming.get("broker", {})
        if streaming.get("streaming_enabled") and settings.app_env != "testing":
            if not broker.get("connected"):
                alerts.append(_make_alert(
                    alert_id="ALT-BRK-01",
                    severity="CRITICAL",
                    category="streaming",
                    component="nats_jetstream",
                    title="NATS JetStream broker disconnected",
                    actual_value="DISCONNECTED",
                    threshold="connected=true",
                    probable_cause="nats-server daemon stopped or unreachable on configured NATS_URL",
                    detected_at=now_iso,
                ))

            sources = streaming.get("sources", [])
            disconnected_sources = [s for s in sources if not s.get("connected")]
            if sources and len(disconnected_sources) == len(sources):
                alerts.append(_make_alert(
                    alert_id="ALT-SRC-ALL",
                    severity="CRITICAL",
                    category="streaming",
                    component="hot_sources",
                    title="All external exchange connectors disconnected",
                    actual_value=f"0/{len(sources)} connected",
                    threshold=">= 1 connected",
                    probable_cause="Outbound network/DNS outage or upstream WebSocket endpoint refusal",
                    detected_at=now_iso,
                ))
            else:
                for src in disconnected_sources:
                    alerts.append(_make_alert(
                        alert_id=f"ALT-SRC-{src.get('source_id', 'unknown')}",
                        severity="WARNING",
                        category="streaming",
                        component=str(src.get("source_id")),
                        venue=src.get("venue"),
                        market_type=src.get("market_type"),
                        title=f"Exchange connector disconnected: {src.get('name')}",
                        actual_value=str(src.get("status", "DISCONNECTED")),
                        threshold="connected=true",
                        probable_cause=str(src.get("last_error") or "WebSocket disconnect or reconnect backoff"),
                        detected_at=now_iso,
                    ))

        # 3. Queue Congestion & Broker Lag
        queue = streaming.get("queue", {})
        occ = float(queue.get("occupancy_pct", 0.0))
        if queue.get("backpressure_active") or occ >= 70.0:
            alerts.append(_make_alert(
                alert_id="ALT-QUE-01",
                severity="CRITICAL" if occ >= 90.0 else "WARNING",
                category="streaming",
                component="bounded_queue",
                title="Bounded producer queue pressure / backpressure active",
                actual_value=f"{queue.get('queue_depth', 0)}/{queue.get('queue_maxsize', 0)} ({occ:.1f}%)",
                threshold="< 70% occupancy",
                probable_cause="Downstream NATS broker publish latency slower than ingress tick rate",
                detected_at=now_iso,
            ))

        lag = int(broker.get("total_consumer_lag", 0))
        if lag > 500:
            alerts.append(_make_alert(
                alert_id="ALT-LAG-01",
                severity="CRITICAL" if lag > 2000 else "WARNING",
                category="streaming",
                component="nats_consumer",
                title="JetStream consumer lag elevated",
                actual_value=f"{lag} msgs",
                threshold="<= 500 msgs",
                probable_cause="Consumer batch persistence slower than publish rate or consumer paused",
                detected_at=now_iso,
            ))

        # 4. Data Freshness SLA
        for item in streaming.get("freshness", []):
            age = float(item.get("age_sec", 0.0))
            if age > settings.observability.freshness_warn_sec:
                alerts.append(_make_alert(
                    alert_id=f"ALT-FRE-{item['venue']}-{item['symbol']}-{item['stream']}",
                    severity="CRITICAL" if age > settings.observability.freshness_crit_sec else "WARNING",
                    category="streaming",
                    component="data_freshness",
                    venue=item["venue"],
                    market_type=item["market_type"],
                    instrument_id=item["symbol"],
                    title=f"Stream data stale for {item['venue']} {item['symbol']} ({item['stream']})",
                    actual_value=f"{age:.1f}s",
                    threshold=f"<= {settings.observability.freshness_warn_sec:.0f}s",
                    probable_cause="Upstream exchange feed silent, disconnected, or consumer stalled",
                    detected_at=now_iso,
                ))

        # 5. Process & Host Resources
        measured = resources.get("measured", {})
        budget_pct = float(measured.get("budget_utilization_pct", 0.0))
        if budget_pct >= 80.0:
            alerts.append(_make_alert(
                alert_id="ALT-MEM-01",
                severity="CRITICAL" if budget_pct >= 95.0 else "WARNING",
                category="resource",
                component="process_memory",
                title="Process RSS approaching runtime profile budget ceiling",
                actual_value=f"{measured.get('process_rss_mb', 0)} MB ({budget_pct:.1f}%)",
                threshold="< 80% of budget",
                probable_cause="Buffered micro-batch accumulation, DuckDB query peak, or ML workload in process",
                detected_at=now_iso,
            ))

        host_avail = float(measured.get("host_ram_available_mb", 9999.0))
        host_ram_pct = float(measured.get("host_ram_used_pct", 0.0))
        if host_avail < 1024.0 or host_ram_pct >= 85.0:
            alerts.append(_make_alert(
                alert_id="ALT-RAM-01",
                severity="CRITICAL" if (host_avail < 512.0 or host_ram_pct >= 95.0) else "WARNING",
                category="resource",
                component="host_memory",
                title="Host physical RAM headroom constrained",
                actual_value=f"{host_avail:.0f} MB free ({host_ram_pct:.1f}% used)",
                threshold=">= 1024 MB free / < 85% used",
                probable_cause="Combined host processes consuming physical memory",
                detected_at=now_iso,
            ))

        host_cpu = float(measured.get("host_cpu_percent", 0.0))
        if host_cpu >= 85.0:
            alerts.append(_make_alert(
                alert_id="ALT-CPU-01",
                severity="CRITICAL" if host_cpu >= 95.0 else "WARNING",
                category="resource",
                component="host_cpu",
                title="High host CPU utilization",
                actual_value=f"{host_cpu:.1f}%",
                threshold="< 85%",
                probable_cause="Heavy compaction, ML training, or concurrent system workload",
                detected_at=now_iso,
            ))

        disk_free = float(measured.get("disk_free_gb", 999.0))
        disk_pct = float(measured.get("disk_used_pct", 0.0))
        if disk_free < 10.0 or disk_pct >= 85.0:
            alerts.append(_make_alert(
                alert_id="ALT-DSK-01",
                severity="CRITICAL" if (disk_free < 2.0 or disk_pct >= 95.0) else "WARNING",
                category="resource",
                component="disk",
                title="Disk space headroom low",
                actual_value=f"{disk_free:.2f} GB free ({disk_pct:.1f}% used)",
                threshold=">= 10 GB free / < 85% used",
                probable_cause="Medallion layer accumulation or host filesystem growth",
                detected_at=now_iso,
            ))

        # 6. Storage Layer Retention Pressure
        for layer in storage.get("layers", []):
            util = layer.get("utilization_pct")
            if util is not None and util >= 85.0:
                alerts.append(_make_alert(
                    alert_id=f"ALT-STG-{layer['layer'].upper()}",
                    severity="CRITICAL" if util >= 100.0 else "WARNING",
                    category="storage",
                    component=f"storage_{layer['layer']}",
                    title=f"{layer['layer'].title()} layer approaching retention budget cap",
                    actual_value=f"{layer['size_mb']:.2f} MB ({util:.1f}%)",
                    threshold="< 85% of retention cap",
                    probable_cause="High ingestion write volume; run Governance retention pruning",
                    detected_at=now_iso,
                ))

        # 7. Reliability: DLQ, Failed Batches, Gaps & Orphans
        dlq_q = int(reliability.get("dlq", {}).get("quarantined", 0))
        if dlq_q > 0:
            alerts.append(_make_alert(
                alert_id="ALT-DLQ-01",
                severity="WARNING",
                category="recovery",
                component="dlq",
                title="Quarantined messages present in Dead-Letter Queue",
                actual_value=f"{dlq_q} quarantined",
                threshold="0 quarantined",
                probable_cause="Schema validation error, poison vendor frame, or max-deliveries exceeded",
                detected_at=now_iso,
            ))

        failed_batches = int(reliability.get("batches", {}).get("failed_count", 0))
        if failed_batches > 0:
            alerts.append(_make_alert(
                alert_id="ALT-BAT-01",
                severity="CRITICAL",
                category="recovery",
                component="batch_ledger",
                title="Failed batch commits recorded in BatchLedger",
                actual_value=str(failed_batches),
                threshold="0 failed batches",
                probable_cause="Micro-batch write or SQL commit aborted prior to completion",
                detected_at=now_iso,
            ))

        gaps = int(reliability.get("gaps", {}).get("total_detected_gaps", 0))
        if gaps > 0:
            alerts.append(_make_alert(
                alert_id="ALT-GAP-01",
                severity="WARNING",
                category="recovery",
                component="gap_detector",
                title="Unhealed time-series candle gaps detected",
                actual_value=f"{gaps} gaps",
                threshold="0 gaps",
                probable_cause="Exchange WS outage or incomplete backfill interval",
                detected_at=now_iso,
            ))

        orphans = int(reliability.get("staging_orphans", {}).get("count", 0))
        if orphans > 0:
            alerts.append(_make_alert(
                alert_id="ALT-ORP-01",
                severity="INFO",
                category="recovery",
                component="staging_files",
                title="Staging / spool artifacts detected",
                actual_value=f"{orphans} files",
                threshold="0 leftover files",
                probable_cause="Shutdown producer spool or pending compaction staging artifact",
                detected_at=now_iso,
            ))

        # 8. Data Quality Scorecard
        if dq_overview:
            latest_status = str(dq_overview.get("latest_status") or dq_overview.get("status") or "").upper()
            if latest_status in {"FAILED", "WARNING"}:
                alerts.append(_make_alert(
                    alert_id="ALT-DQ-01",
                    severity="CRITICAL" if latest_status == "FAILED" else "WARNING",
                    category="data_quality",
                    component="dq_engine",
                    title=f"Latest Data Quality evaluation reported {latest_status}",
                    actual_value=latest_status,
                    threshold="PASSED",
                    probable_cause="One or more of the 13 DQ SLA contracts violated",
                    detected_at=now_iso,
                ))

        # Track state transitions into bounded incident history
        with self._lock:
            curr_ids = {a["alert_id"]: a["severity"] for a in alerts}
            for a in alerts:
                if self._active_ids.get(a["alert_id"]) != a["severity"]:
                    self._recent_history.appendleft(dict(a))
            self._active_ids = curr_ids

        return alerts

    def recent_history(self, limit: int = 50) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self._recent_history)[:limit]


class HealthAggregator:
    """Computes truthful system & dependency health without hardcoded OPERATIONAL fallbacks."""

    @staticmethod
    def aggregate(
        *,
        db_connected: bool,
        resources: Dict[str, Any],
        streaming: Dict[str, Any],
        reliability: Dict[str, Any],
        alerts: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        streaming_enabled = bool(streaming.get("streaming_enabled", True)) and settings.app_env != "testing"
        broker_ok = bool(streaming.get("broker", {}).get("connected", False))
        sources = streaming.get("sources", [])
        workers = resources.get("workers", {})
        worker_status = str(workers.get("status", "UNAVAILABLE"))

        has_critical = any(a["severity"] == "CRITICAL" for a in alerts)
        has_warning = any(a["severity"] == "WARNING" for a in alerts)
        any_stale = any(
            s.get("status") == "STALE" for s in sources
        ) or any(
            f.get("status") in {"STALE", "CRITICAL"} for f in streaming.get("freshness", [])
        ) or (not settings.streaming.embedded_in_api and streaming_enabled and worker_status == "STALE")
        any_recovering = bool(
            reliability.get("gaps", {}).get("active_backfills")
            or any(s.get("status") == "RECOVERING" for s in sources)
            or reliability.get("recovery", {}).get("last_batch_state") in {"NAK_RETRY", "NAK_POST_COMMIT"}
        )

        # Dependency breakdown
        dependencies: Dict[str, Dict[str, Any]] = {
            "database": {
                "status": "HEALTHY" if db_connected else "CRITICAL",
                "detail": "Connected" if db_connected else "SELECT 1 failed",
            },
            "broker": {
                "status": (
                    "UNAVAILABLE" if not streaming_enabled
                    else ("HEALTHY" if broker_ok else "CRITICAL")
                ),
                "detail": (
                    "Streaming disabled in current mode" if not streaming_enabled
                    else (f"NATS JetStream ({streaming.get('broker', {}).get('messages', 0)} msgs)" if broker_ok else "Disconnected")
                ),
            },
            "exchanges": {
                "status": (
                    "UNAVAILABLE" if not streaming_enabled or not sources
                    else (
                        "CRITICAL" if all(not s.get("connected") for s in sources)
                        else (
                            "RECOVERING" if any(s.get("status") == "RECOVERING" for s in sources)
                            else (
                                "STALE" if any(s.get("status") == "STALE" for s in sources)
                                else ("DEGRADED" if any(not s.get("connected") for s in sources) else "HEALTHY")
                            )
                        )
                    )
                ),
                "detail": f"{sum(1 for s in sources if s.get('connected'))}/{len(sources)} connected",
            },
            "workers": {
                "status": (
                    "HEALTHY" if (settings.streaming.embedded_in_api and db_connected)
                    else (
                        "UNAVAILABLE" if not streaming_enabled
                        else ("HEALTHY" if worker_status == "ALIVE" else worker_status)
                    )
                ),
                "detail": (
                    "Embedded runtime active" if settings.streaming.embedded_in_api
                    else f"{workers.get('active_workers', 0)} active ({worker_status})"
                ),
            },
            "storage": {
                "status": (
                    "CRITICAL" if float(resources.get("measured", {}).get("disk_free_gb", 99.0)) < 2.0
                    else (
                        "DEGRADED" if any(a["category"] in {"storage", "resource"} and a["component"] == "disk" for a in alerts)
                        else "HEALTHY"
                    )
                ),
                "detail": f"{resources.get('measured', {}).get('disk_free_gb', '—')} GB free",
            },
        }

        if not db_connected or has_critical:
            overall = "CRITICAL"
        elif any_recovering:
            overall = "RECOVERING"
        elif any_stale:
            overall = "STALE"
        elif has_warning:
            overall = "DEGRADED"
        elif not streaming_enabled:
            overall = "HEALTHY"
        else:
            overall = "HEALTHY"

        return {
            "overall_status": overall,
            "dependencies": dependencies,
            "alert_counts": {
                "critical": sum(1 for a in alerts if a["severity"] == "CRITICAL"),
                "warning": sum(1 for a in alerts if a["severity"] == "WARNING"),
                "info": sum(1 for a in alerts if a["severity"] == "INFO"),
                "total": len(alerts),
            },
            "evaluated_at": datetime.now(timezone.utc).isoformat(),
        }
