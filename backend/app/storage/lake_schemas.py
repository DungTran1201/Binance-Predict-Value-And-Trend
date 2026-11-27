"""Canonical PyArrow Lakehouse Schemas and Kline Promotion Rules.

Separated from `medallion.py` (Single Responsibility Principle) so storage
contracts and deterministic merge semantics can be imported independently.
"""

from datetime import datetime, timezone
import hashlib
import json
from typing import Any, Dict, Optional
import pyarrow as pa


class CorruptParquetError(RuntimeError):
    """Raised when reading an existing Parquet partition fails instead of silently dropping data."""


SILVER_KLINE_SCHEMA_VERSION = "1.2.0"
SILVER_KLINE_SCHEMA = pa.schema([
    ("venue", pa.string()),
    ("market_type", pa.string()),
    ("instrument_id", pa.string()),
    ("symbol", pa.string()),
    ("base_asset", pa.string()),
    ("quote_asset", pa.string()),
    ("price_type", pa.string()),
    ("timeframe", pa.string()),
    ("open_time", pa.timestamp("us")),
    ("close_time", pa.timestamp("us")),
    ("open", pa.float64()),
    ("high", pa.float64()),
    ("low", pa.float64()),
    ("close", pa.float64()),
    ("volume", pa.float64()),
    ("quote_asset_volume", pa.float64()),
    ("number_of_trades", pa.int64()),
    ("taker_buy_base_asset_volume", pa.float64()),
    ("taker_buy_quote_asset_volume", pa.float64()),
    ("is_closed", pa.bool_()),
    ("source", pa.string()),
    ("ingestion_time", pa.timestamp("us")),
])

SILVER_TRADE_SCHEMA_VERSION = "1.2.0"
SILVER_TRADE_SCHEMA = pa.schema([
    ("venue", pa.string()),
    ("market_type", pa.string()),
    ("instrument_id", pa.string()),
    ("symbol", pa.string()),
    ("base_asset", pa.string()),
    ("quote_asset", pa.string()),
    ("price_type", pa.string()),
    ("agg_trade_id", pa.int64()),
    ("price", pa.float64()),
    ("quantity", pa.float64()),
    ("quote_quantity", pa.float64()),
    ("is_buyer_maker", pa.bool_()),
    ("trade_time", pa.timestamp("us")),
    ("event_time", pa.timestamp("us")),
    ("ingestion_time", pa.timestamp("us")),
    ("source", pa.string()),
])

GOLD_ANALYTICS_SCHEMA_VERSION = "1.0.0"
GOLD_ANALYTICS_SCHEMA = pa.schema([
    ("symbol", pa.string()),
    ("timeframe", pa.string()),
    ("open_time", pa.timestamp("us")),
    ("close", pa.float64()),
    ("volume", pa.float64()),
    ("simple_return", pa.float64()),
    ("log_return", pa.float64()),
    ("atr_14", pa.float64()),
    ("vwap", pa.float64()),
    ("vol_7_ann_pct", pa.float64()),
    ("vol_14_ann_pct", pa.float64()),
    ("vol_30_ann_pct", pa.float64()),
    ("running_peak", pa.float64()),
    ("drawdown_pct", pa.float64()),
])

GOLD_FEATURE_SCHEMA_VERSION = "1.0.0"
GOLD_FEATURE_SCHEMA = pa.schema([
    ("symbol", pa.string()),
    ("timeframe", pa.string()),
    ("open_time", pa.timestamp("us")),
    ("close", pa.float64()),
    ("return_1", pa.float64()),
    ("return_3", pa.float64()),
    ("return_6", pa.float64()),
    ("return_12", pa.float64()),
    ("return_24", pa.float64()),
    ("ratio_sma_7", pa.float64()),
    ("ratio_sma_14", pa.float64()),
    ("ratio_sma_50", pa.float64()),
    ("ratio_ema_14", pa.float64()),
    ("ratio_sma_cross", pa.float64()),
    ("volatility_7", pa.float64()),
    ("volatility_14", pa.float64()),
    ("volatility_30", pa.float64()),
    ("rsi_14", pa.float64()),
    ("rsi_7", pa.float64()),
    ("boll_pct_b", pa.float64()),
    ("macd_line", pa.float64()),
    ("macd_signal", pa.float64()),
    ("macd_hist", pa.float64()),
    ("atr_norm", pa.float64()),
    ("volume_ratio_14", pa.float64()),
    ("volume_change_1", pa.float64()),
    ("lag_return_1", pa.float64()),
    ("lag_return_2", pa.float64()),
    ("lag_return_3", pa.float64()),
])


def _schema_hash(schema: pa.Schema) -> str:
    canonical = json.dumps([(f.name, str(f.type), f.nullable) for f in schema], sort_keys=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _parse_dt(val: Any) -> datetime:
    if isinstance(val, datetime):
        return val.astimezone(timezone.utc).replace(tzinfo=None) if val.tzinfo else val
    dt = datetime.fromisoformat(str(val).replace("Z", "+00:00"))
    return dt.astimezone(timezone.utc).replace(tzinfo=None) if dt.tzinfo else dt


def merge_kline_records(
    existing: Optional[Dict[str, Any]],
    incoming: Dict[str, Any],
    force_reconcile: bool = False,
) -> Dict[str, Any]:
    """Unified open->closed promotion rule for SQL & Silver Parquet klines.

    - None -> incoming: INSERT
    - open + closed -> incoming: PROMOTE to closed
    - open + open -> incoming if newer close_time and volume >= existing
    - closed + open -> existing: REJECT downgrade
    - closed + closed -> existing (or incoming if force_reconcile=True)
    """
    if existing is None:
        return incoming
    ex_closed = bool(existing.get("is_closed", False))
    in_closed = bool(incoming.get("is_closed", False))
    if not ex_closed and in_closed:
        return incoming
    if not ex_closed and not in_closed:
        ex_ct = _parse_dt(existing["close_time"])
        in_ct = _parse_dt(incoming["close_time"])
        if in_ct >= ex_ct and float(incoming["volume"]) >= float(existing["volume"]):
            return incoming
        return existing
    if ex_closed and not in_closed:
        return existing
    return incoming if force_reconcile else existing
