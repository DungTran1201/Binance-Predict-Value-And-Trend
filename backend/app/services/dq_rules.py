"""Strategy & Registry Pattern for Data Quality Rules (Kline & AggTrade).

Each rule is an isolated, single-purpose evaluator implementing `KlineQualityRule`
or `AggTradeQualityRule` so new checks can be added without modifying the service
orchestration loop (Open/Closed Principle).
"""

from dataclasses import dataclass
from datetime import datetime, timedelta
import json
import math
from typing import Any, Dict, List, Optional, Protocol, Sequence, Tuple

from backend.app.models.data_quality import DataQualityResult
from backend.app.schemas.events import infer_base_quote


@dataclass(frozen=True)
class KlineDQContext:
    """Immutable evaluation context shared across kline quality rules."""

    run_id: int
    symbol: str
    timeframe: str
    klines: Sequence[Any]
    now_utc: datetime
    expected_delta: timedelta


class KlineQualityRule(Protocol):
    """Strategy contract for a single kline data-quality rule."""

    rule_id: str

    def evaluate(self, ctx: KlineDQContext) -> DataQualityResult:
        """Evaluate the rule against `ctx` and return a `DataQualityResult`."""
        ...


def _make_result(
    run_id: int,
    rule_id: str,
    rule_name: str,
    category: str,
    severity: str,
    failures: int,
    pass_msg: str,
    fail_msg: str,
    samples: Optional[List[Dict[str, Any]]] = None,
) -> DataQualityResult:
    """Construct a standardized `DataQualityResult` record."""
    return DataQualityResult(
        run_id=run_id,
        rule_id=rule_id,
        rule_name=rule_name,
        category=category,
        severity=severity,
        status="PASS" if failures == 0 else "FAIL",
        failed_records_count=failures,
        sample_failures=json.dumps(samples) if samples else None,
        message=pass_msg if failures == 0 else fail_msg,
    )


class SchemaAdherenceRule:
    """DQ-SCH-01: Verify numeric OHLCV types and datetime open_time."""

    rule_id = "DQ-SCH-01"

    def evaluate(self, ctx: KlineDQContext) -> DataQualityResult:
        failures = sum(
            1
            for k in ctx.klines
            if (
                not isinstance(k.open, (int, float))
                or not isinstance(k.close, (int, float))
                or not isinstance(k.high, (int, float))
                or not isinstance(k.low, (int, float))
                or not isinstance(k.volume, (int, float))
                or not isinstance(k.open_time, datetime)
            )
        )
        return _make_result(
            run_id=ctx.run_id,
            rule_id=self.rule_id,
            rule_name="Schema & Column Type Adherence",
            category="SCHEMA",
            severity="CRITICAL",
            failures=failures,
            pass_msg=f"All {len(ctx.klines)} records match the expected OHLCV typed schema.",
            fail_msg=f"{failures} records violate data types.",
        )


class NonNullRule:
    """DQ-NUL-01: Ensure mandatory OHLCV and timestamp columns are non-null and finite."""

    rule_id = "DQ-NUL-01"

    def evaluate(self, ctx: KlineDQContext) -> DataQualityResult:
        failures = 0
        samples: List[Dict[str, Any]] = []
        for k in ctx.klines:
            has_null = (
                k.open is None or math.isnan(k.open)
                or k.high is None or math.isnan(k.high)
                or k.low is None or math.isnan(k.low)
                or k.close is None or math.isnan(k.close)
                or k.volume is None or math.isnan(k.volume)
                or k.open_time is None or k.close_time is None
            )
            if has_null:
                failures += 1
                if len(samples) < 3:
                    samples.append({"open_time": k.open_time.isoformat() if k.open_time else None})
        return _make_result(
            run_id=ctx.run_id,
            rule_id=self.rule_id,
            rule_name="Non-Null Mandatory Price & Timestamp Columns",
            category="COMPLETENESS",
            severity="CRITICAL",
            failures=failures,
            pass_msg="Zero null or NaN values detected in mandatory OHLCV columns.",
            fail_msg=f"{failures} records contain null or NaN values.",
            samples=samples,
        )


class UniqueKeyRule:
    """DQ-UNI-01: Enforce uniqueness on (symbol, timeframe, open_time)."""

    rule_id = "DQ-UNI-01"

    def evaluate(self, ctx: KlineDQContext) -> DataQualityResult:
        seen: set[Tuple[str, str, datetime]] = set()
        samples: List[Dict[str, Any]] = []
        for k in ctx.klines:
            key = (k.symbol, k.timeframe, k.open_time)
            if key in seen:
                if len(samples) < 3:
                    samples.append({"open_time": k.open_time.isoformat()})
            else:
                seen.add(key)
        dup_count = len(ctx.klines) - len(seen)
        return _make_result(
            run_id=ctx.run_id,
            rule_id=self.rule_id,
            rule_name="Unique Key Constraint (symbol, timeframe, open_time)",
            category="INTEGRITY",
            severity="CRITICAL",
            failures=dup_count,
            pass_msg="All records possess unique composite primary keys.",
            fail_msg=f"{dup_count} duplicate timestamps found.",
            samples=samples,
        )


class MonotonicOrderRule:
    """DQ-ORD-01: Verify strictly increasing open_time sequence."""

    rule_id = "DQ-ORD-01"

    def evaluate(self, ctx: KlineDQContext) -> DataQualityResult:
        violations = 0
        samples: List[Dict[str, Any]] = []
        for i in range(1, len(ctx.klines)):
            if ctx.klines[i].open_time <= ctx.klines[i - 1].open_time:
                violations += 1
                if len(samples) < 3:
                    samples.append({
                        "prev": ctx.klines[i - 1].open_time.isoformat(),
                        "curr": ctx.klines[i].open_time.isoformat(),
                    })
        return _make_result(
            run_id=ctx.run_id,
            rule_id=self.rule_id,
            rule_name="Monotonic Timestamp Sequence (t_i > t_{i-1})",
            category="CONSISTENCY",
            severity="ERROR",
            failures=violations,
            pass_msg="Candles are chronologically ordered with strictly increasing timestamps.",
            fail_msg=f"{violations} out-of-order timestamp steps detected.",
            samples=samples,
        )


class GapContinuityRule:
    """DQ-GAP-01: Flag time-series gaps exceeding 1.5x the expected candle interval."""

    rule_id = "DQ-GAP-01"

    def evaluate(self, ctx: KlineDQContext) -> DataQualityResult:
        gap_count = 0
        samples: List[Dict[str, Any]] = []
        tolerance = ctx.expected_delta * 1.5
        for i in range(1, len(ctx.klines)):
            diff = ctx.klines[i].open_time - ctx.klines[i - 1].open_time
            if diff > tolerance:
                gap_count += 1
                if len(samples) < 3:
                    samples.append({
                        "from": ctx.klines[i - 1].open_time.isoformat(),
                        "to": ctx.klines[i].open_time.isoformat(),
                        "gap_hours": round(diff.total_seconds() / 3600.0, 2),
                    })
        return _make_result(
            run_id=ctx.run_id,
            rule_id=self.rule_id,
            rule_name=f"Interval Continuity & Gap Tolerance ({ctx.timeframe})",
            category="CONSISTENCY",
            severity="WARNING",
            failures=gap_count,
            pass_msg="No interval gaps detected across the evaluation window.",
            fail_msg=f"{gap_count} time series continuity gaps detected (exceeding 1.5x interval).",
            samples=samples,
        )


class OhlcGeometryRule:
    """DQ-REL-01: Verify High >= Open/Close/Low and Low <= Open/Close/High."""

    rule_id = "DQ-REL-01"

    def evaluate(self, ctx: KlineDQContext) -> DataQualityResult:
        violations = 0
        samples: List[Dict[str, Any]] = []
        for k in ctx.klines:
            invalid = (
                k.high < k.low
                or k.high < k.open
                or k.high < k.close
                or k.low > k.open
                or k.low > k.close
            )
            if invalid:
                violations += 1
                if len(samples) < 3:
                    samples.append({
                        "time": k.open_time.isoformat(),
                        "O": k.open, "H": k.high, "L": k.low, "C": k.close,
                    })
        return _make_result(
            run_id=ctx.run_id,
            rule_id=self.rule_id,
            rule_name="OHLC Price Geometry Consistency (H >= O/C/L, L <= O/C/H)",
            category="INTEGRITY",
            severity="CRITICAL",
            failures=violations,
            pass_msg="100% of candles satisfy High >= Low and extremes bound Open/Close.",
            fail_msg=f"{violations} candles violate basic OHLC relationship rules.",
            samples=samples,
        )


class NonNegativeVolumeRule:
    """DQ-VOL-01: Ensure trading volume is >= 0."""

    rule_id = "DQ-VOL-01"

    def evaluate(self, ctx: KlineDQContext) -> DataQualityResult:
        failures = sum(1 for k in ctx.klines if k.volume < 0)
        return _make_result(
            run_id=ctx.run_id,
            rule_id=self.rule_id,
            rule_name="Non-Negative Trading Volume (Volume >= 0)",
            category="INTEGRITY",
            severity="ERROR",
            failures=failures,
            pass_msg="Trading volume values are non-negative.",
            fail_msg=f"{failures} records contain negative trading volume.",
        )


class TemporalValidityRule:
    """DQ-FUT-01: Reject candles whose open_time lies >5 minutes in the future."""

    rule_id = "DQ-FUT-01"

    def evaluate(self, ctx: KlineDQContext) -> DataQualityResult:
        cutoff = ctx.now_utc + timedelta(minutes=5)
        failures = sum(1 for k in ctx.klines if k.open_time > cutoff)
        return _make_result(
            run_id=ctx.run_id,
            rule_id=self.rule_id,
            rule_name="Timestamp Temporal Validity (open_time <= now_utc)",
            category="CONSISTENCY",
            severity="CRITICAL",
            failures=failures,
            pass_msg="Zero candles have future open timestamps relative to current UTC.",
            fail_msg=f"{failures} candles have future timestamps.",
        )


class PriceSpikeAnomalyRule:
    """DQ-OUT-01: Flag single-bar close-to-close jumps > 35%."""

    rule_id = "DQ-OUT-01"

    def evaluate(self, ctx: KlineDQContext) -> DataQualityResult:
        spikes = 0
        samples: List[Dict[str, Any]] = []
        for i in range(1, len(ctx.klines)):
            prev_close = ctx.klines[i - 1].close
            curr_close = ctx.klines[i].close
            if prev_close > 0:
                ret = abs(curr_close - prev_close) / prev_close
                if ret > 0.35:
                    spikes += 1
                    if len(samples) < 3:
                        samples.append({
                            "time": ctx.klines[i].open_time.isoformat(),
                            "change_pct": round(ret * 100.0, 2),
                            "prev": prev_close,
                            "curr": curr_close,
                        })
        return _make_result(
            run_id=ctx.run_id,
            rule_id=self.rule_id,
            rule_name="Single-Bar Extreme Price Spike Anomaly Flag (> 35% jump)",
            category="ANOMALY",
            severity="WARNING",
            failures=spikes,
            pass_msg="No extreme single-bar price spikes detected in evaluation window.",
            fail_msg=f"{spikes} bars exhibited single-interval jumps > 35% (flagged for review).",
            samples=samples,
        )


class FreshnessSlaRule:
    """DQ-FRE-01: Verify latest candle close_time satisfies freshness SLA."""

    rule_id = "DQ-FRE-01"

    def evaluate(self, ctx: KlineDQContext) -> DataQualityResult:
        latest_candle = ctx.klines[-1]
        candle_age = ctx.now_utc - latest_candle.close_time
        max_acceptable_delay = max(ctx.expected_delta * 3, timedelta(hours=2))
        is_fresh = candle_age <= max_acceptable_delay
        return _make_result(
            run_id=ctx.run_id,
            rule_id=self.rule_id,
            rule_name="Data Freshness SLA Adherence",
            category="COMPLETENESS",
            severity="WARNING",
            failures=0 if is_fresh else 1,
            pass_msg=f"Dataset is up to date. Latest candle age: {int(candle_age.total_seconds() / 60)} minutes.",
            fail_msg=f"Dataset is stale. Latest candle is {int(candle_age.total_seconds() / 3600)} hours old (exceeds SLA).",
        )


class SourceProvenanceRule:
    """DQ-PRV-01: Verify venue, market_type, instrument_id, and price_type provenance."""

    rule_id = "DQ-PRV-01"

    def evaluate(self, ctx: KlineDQContext) -> DataQualityResult:
        failures = 0
        samples: List[Dict[str, Any]] = []
        valid_markets = {"spot", "perpetual_futures", "futures", "index"}
        for k in ctx.klines:
            venue = getattr(k, "venue", None)
            market_type = getattr(k, "market_type", None)
            instrument_id = getattr(k, "instrument_id", None)
            price_type = getattr(k, "price_type", None)
            if not venue or not instrument_id or market_type not in valid_markets or not price_type:
                failures += 1
                if len(samples) < 3:
                    samples.append({
                        "open_time": k.open_time.isoformat() if k.open_time else None,
                        "venue": venue,
                        "market_type": market_type,
                        "instrument_id": instrument_id,
                    })
        return _make_result(
            run_id=ctx.run_id,
            rule_id=self.rule_id,
            rule_name="Multi-Venue Source & Instrument Provenance",
            category="PROVENANCE",
            severity="ERROR",
            failures=failures,
            pass_msg="All records carry valid venue, market_type, instrument_id, and price_type.",
            fail_msg=f"{failures} records lack valid source/instrument provenance.",
            samples=samples,
        )


class QuoteCurrencyConsistencyRule:
    """DQ-CUR-01: Prevent USD vs USDT quote currency conflation."""

    rule_id = "DQ-CUR-01"

    def evaluate(self, ctx: KlineDQContext) -> DataQualityResult:
        failures = 0
        samples: List[Dict[str, Any]] = []
        for k in ctx.klines:
            inst = getattr(k, "instrument_id", None) or k.symbol
            quote = getattr(k, "quote_asset", None)
            _, inferred_quote = infer_base_quote(inst)
            if quote and inferred_quote != "UNKNOWN" and quote.upper() != inferred_quote:
                failures += 1
                if len(samples) < 3:
                    samples.append({"instrument_id": inst, "quote_asset": quote, "expected": inferred_quote})
        return _make_result(
            run_id=ctx.run_id,
            rule_id=self.rule_id,
            rule_name="Quote Currency Consistency (USD vs USDT Isolation)",
            category="INTEGRITY",
            severity="CRITICAL",
            failures=failures,
            pass_msg="All records maintain consistent quote currency semantics.",
            fail_msg=f"{failures} records exhibit quote currency mismatch (USD/USDT conflation).",
            samples=samples,
        )


class FinancialPriceValidityRule:
    """DQ-FIN-01: Verify strictly positive finite OHLC prices."""

    rule_id = "DQ-FIN-01"

    def evaluate(self, ctx: KlineDQContext) -> DataQualityResult:
        failures = 0
        samples: List[Dict[str, Any]] = []
        for k in ctx.klines:
            vals = (k.open, k.high, k.low, k.close)
            if any(v is None or not math.isfinite(v) or v <= 0.0 for v in vals):
                failures += 1
                if len(samples) < 3:
                    samples.append({"open_time": k.open_time.isoformat() if k.open_time else None})
        return _make_result(
            run_id=ctx.run_id,
            rule_id=self.rule_id,
            rule_name="Financial Price Positivity & Finiteness",
            category="INTEGRITY",
            severity="CRITICAL",
            failures=failures,
            pass_msg="All OHLC prices are strictly positive and finite.",
            fail_msg=f"{failures} candles contain non-positive or non-finite prices.",
            samples=samples,
        )


DEFAULT_KLINE_RULES: Tuple[KlineQualityRule, ...] = (
    SchemaAdherenceRule(),
    NonNullRule(),
    UniqueKeyRule(),
    MonotonicOrderRule(),
    GapContinuityRule(),
    OhlcGeometryRule(),
    NonNegativeVolumeRule(),
    TemporalValidityRule(),
    PriceSpikeAnomalyRule(),
    FreshnessSlaRule(),
    SourceProvenanceRule(),
    QuoteCurrencyConsistencyRule(),
    FinancialPriceValidityRule(),
)


def evaluate_kline_rules(
    ctx: KlineDQContext,
    rules: Sequence[KlineQualityRule] = DEFAULT_KLINE_RULES,
) -> List[DataQualityResult]:
    """Execute registered kline data-quality rules against `ctx`."""
    return [rule.evaluate(ctx) for rule in rules]
