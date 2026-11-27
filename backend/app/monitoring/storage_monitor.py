"""Incremental storage accounting and background filesystem reconciliation (zero API-path lake scans)."""

from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from backend.app.core.config import settings
from backend.app.core.metrics import (
    _get_cached_storage_layers,
    collect_resource_snapshot_cached_only,
    get_storage_snapshot_fast,
)
from backend.app.storage import get_data_root
import asyncio


LAYER_CAPS_MB: Dict[str, Optional[float]] = {}


def _configured_layer_caps() -> Dict[str, Optional[float]]:
    return {
        "bronze": float(settings.resources.retention_bronze_max_mb),
        "silver": float(settings.resources.retention_silver_max_mb),
        "gold": float(settings.resources.retention_gold_max_mb),
        "nats": float(settings.streaming.nats_max_file_mb),
        "dlq": float(settings.resources.producer_spool_max_mb),
        "models": None,
        "checkpoints": None,
        "warehouse": None,
        "tmp": None,
        "metadata_db": None,
        "metadata_wal": None,
    }


class StorageMonitor:
    """Provides instant cached/incremental layer sizes and coarse background disk reconciliation."""

    @staticmethod
    async def reconcile_async(data_dir: Optional[Path] = None, force: bool = True) -> Dict[str, int]:
        """Run directory scan off the event loop in background maintenance task."""
        base = data_dir or get_data_root()
        ttl = float(settings.observability.storage_reconcile_interval_sec)
        return await asyncio.to_thread(_get_cached_storage_layers, base, ttl, force)

    @staticmethod
    def snapshot(
        data_dir: Optional[Path] = None,
        history_samples: Optional[List[Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        """Return O(1) storage breakdown, retention caps, and growth rates from bounded telemetry history."""
        base = data_dir or get_data_root()
        layer_bytes, reconciled_at, cache_warm = get_storage_snapshot_fast(base)
        caps = _configured_layer_caps()
        now = datetime.now(timezone.utc)
        age_sec = round(max(0.0, (now - reconciled_at).total_seconds()), 1) if reconciled_at else None

        # Compute growth rates (MB/hour) only when >= 2 historical points span >= 30s
        growth_mb_per_hr: Dict[str, Optional[float]] = {}
        if history_samples and len(history_samples) >= 2:
            oldest = history_samples[0]
            newest = history_samples[-1]
            try:
                t0 = datetime.fromisoformat(str(oldest["sampled_at"]).replace("Z", "+00:00"))
                t1 = datetime.fromisoformat(str(newest["sampled_at"]).replace("Z", "+00:00"))
                dt_hr = (t1 - t0).total_seconds() / 3600.0
                if dt_hr >= (30.0 / 3600.0):
                    for key in ("bronze", "silver", "gold", "nats", "metadata_db"):
                        v0 = oldest.get(f"{key}_mb")
                        v1 = newest.get(f"{key}_mb")
                        if v0 is not None and v1 is not None:
                            growth_mb_per_hr[key] = round((float(v1) - float(v0)) / dt_hr, 3)
            except Exception:
                pass

        layers: List[Dict[str, Any]] = []
        total_mb = 0.0
        for name, b_val in layer_bytes.items():
            mb = round(b_val / (1024 * 1024), 3)
            total_mb += mb
            cap_mb = caps.get(name)
            util_pct = round((mb / cap_mb) * 100.0, 1) if (cap_mb and cap_mb > 0) else None
            layers.append({
                "layer": name,
                "size_mb": mb,
                "size_bytes": int(b_val),
                "cap_mb": cap_mb,
                "utilization_pct": util_pct,
                "growth_mb_per_hr": growth_mb_per_hr.get(name),
                "telemetry_state": "LIVE" if cache_warm or name in {"metadata_db", "metadata_wal"} else "PENDING_SCAN",
            })

        return {
            "total_tracked_mb": round(total_mb, 3),
            "reconciled_at": reconciled_at.isoformat() if reconciled_at else None,
            "reconcile_age_sec": age_sec,
            "cache_warm": cache_warm,
            "layers": layers,
            "storage_mb": {item["layer"]: item["size_mb"] for item in layers},
        }
