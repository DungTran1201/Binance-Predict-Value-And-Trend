"""Operational telemetry time-series SQL persistence model (bounded retention)."""

from datetime import datetime, timezone
from sqlalchemy import Column, DateTime, Float, Integer, String
from backend.app.core.database import Base


def _utc_now_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class TelemetrySample(Base):
    """Downsampled historical system, storage, and streaming snapshot (capped row count)."""

    __tablename__ = "telemetry_samples"

    id = Column(Integer, primary_key=True, autoincrement=True)
    sampled_at = Column(DateTime, default=_utc_now_naive, nullable=False, index=True)
    profile = Column(String(16), nullable=False)
    health_status = Column(String(24), nullable=False)

    process_rss_mb = Column(Float, nullable=False)
    budget_utilization_pct = Column(Float, nullable=False)
    process_cpu_percent = Column(Float, nullable=False)
    host_cpu_percent = Column(Float, nullable=False)
    host_ram_used_pct = Column(Float, nullable=False)
    host_ram_available_mb = Column(Float, nullable=False)
    disk_used_pct = Column(Float, nullable=False)
    disk_free_gb = Column(Float, nullable=False)

    bronze_mb = Column(Float, default=0.0, nullable=False)
    silver_mb = Column(Float, default=0.0, nullable=False)
    gold_mb = Column(Float, default=0.0, nullable=False)
    nats_mb = Column(Float, default=0.0, nullable=False)
    metadata_db_mb = Column(Float, default=0.0, nullable=False)
    metadata_wal_mb = Column(Float, default=0.0, nullable=False)
    warehouse_mb = Column(Float, default=0.0, nullable=False)
    dlq_mb = Column(Float, default=0.0, nullable=False)
    tmp_mb = Column(Float, default=0.0, nullable=False)

    queue_depth = Column(Integer, default=0, nullable=False)
    broker_messages = Column(Integer, default=0, nullable=False)
    consumer_lag = Column(Integer, default=0, nullable=False)
    events_received = Column(Integer, default=0, nullable=False)
    events_consumed = Column(Integer, default=0, nullable=False)
    throughput_eps = Column(Float, default=0.0, nullable=False)
    dlq_count = Column(Integer, default=0, nullable=False)
    active_alerts = Column(Integer, default=0, nullable=False)
