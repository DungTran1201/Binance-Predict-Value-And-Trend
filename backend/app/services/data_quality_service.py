"""Data Quality Engine & Lineage Service (Batch and Streaming Validation)."""

from datetime import datetime, timezone, timedelta
import json
import math
from typing import List, Dict, Any, Optional
from sqlalchemy import select, and_, func
from sqlalchemy.ext.asyncio import AsyncSession

from backend.app.core.logging import get_logger
from backend.app.core.metrics import DQ_FAILURES
from backend.app.models.market import Kline
from backend.app.models.data_quality import DataQualityRun, DataQualityResult
from backend.app.services.dq_rules import KlineDQContext, evaluate_kline_rules
from backend.app.services.governance_service import GovernanceService
from backend.app.services.sync_service import get_interval_delta

logger = get_logger("DataQualityService")


def _parse_naive_utc(val: Any) -> Optional[datetime]:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.astimezone(timezone.utc).replace(tzinfo=None) if val.tzinfo else val
    try:
        dt = datetime.fromisoformat(str(val).replace("Z", "+00:00"))
        return dt.astimezone(timezone.utc).replace(tzinfo=None) if dt.tzinfo else dt
    except Exception:
        return None


class DataQualityService:
    """Evaluates, records, and reports data quality rules on cryptocurrency records."""

    @staticmethod
    async def _finalize_empty_run(
        db: AsyncSession,
        run: DataQualityRun,
        symbol: str,
        rule_id: str,
        rule_name: str,
        message: str,
        start_time: datetime,
        commit: bool,
    ) -> DataQualityRun:
        """Persist a standardized single-failure run when no rows are available."""
        rule_empty = DataQualityResult(
            run_id=run.id,
            rule_id=rule_id,
            rule_name=rule_name,
            category="COMPLETENESS",
            severity="ERROR",
            status="FAIL",
            failed_records_count=0,
            sample_failures=None,
            message=message,
        )
        db.add(rule_empty)
        DQ_FAILURES.labels(rule_id=rule_id, symbol=symbol).inc()
        run.total_rules_evaluated = 1
        run.rules_passed = 0
        run.rules_failed = 1
        run.status = "FAILED"
        run.duration_ms = (datetime.now(timezone.utc) - start_time).total_seconds() * 1000.0
        if commit:
            await db.commit()
        else:
            await db.flush()
        return run

    @staticmethod
    async def _finalize_run_results(
        db: AsyncSession,
        run: DataQualityRun,
        symbol: str,
        results: List[DataQualityResult],
        start_time: datetime,
        commit: bool,
    ) -> DataQualityRun:
        """Record failure metrics, aggregate run status, and commit/flush."""
        for r in results:
            if r.status == "FAIL":
                DQ_FAILURES.labels(rule_id=r.rule_id, symbol=symbol).inc()

        db.add_all(results)
        run.total_rules_evaluated = len(results)
        run.rules_passed = sum(1 for r in results if r.status == "PASS")
        run.rules_failed = sum(1 for r in results if r.status == "FAIL")

        critical_fails = sum(1 for r in results if r.status == "FAIL" and r.severity == "CRITICAL")
        if critical_fails > 0:
            run.status = "FAILED"
        elif run.rules_failed > 0:
            run.status = "WARNING"
        else:
            run.status = "PASSED"

        run.duration_ms = (datetime.now(timezone.utc) - start_time).total_seconds() * 1000.0
        if commit:
            await db.commit()
        else:
            await db.flush()
        return run

    @staticmethod
    async def evaluate_klines(
        db: AsyncSession,
        symbol: str,
        timeframe: str,
        limit: Optional[int] = 1000,
        check_mode: str = "BATCH",
        commit: bool = True,
    ) -> DataQualityRun:
        """Run all 10 registered data quality rules against stored klines.

        When `commit=False` (e.g. inside `MedallionStreamConsumer.flush_microbatch`), flushes
        to the caller's transaction without executing a premature `db.commit()` (REQ-DP-DEL-04).
        """
        start_time = datetime.now(timezone.utc)
        symbol = symbol.upper()

        stmt = (
            select(Kline)
            .where(and_(Kline.symbol == symbol, Kline.timeframe == timeframe))
            .order_by(Kline.open_time.desc())
        )
        if limit is not None and limit > 0:
            stmt = stmt.limit(limit)
        result = await db.execute(stmt)
        klines = list(reversed(result.scalars().all()))
        row_count = len(klines)

        run = DataQualityRun(
            dataset_name=f"silver_klines_{symbol.lower()}_{timeframe.lower()}",
            check_mode=check_mode.upper(),
            symbol=symbol,
            timeframe=timeframe,
            run_timestamp=start_time.replace(tzinfo=None),
            evaluated_row_count=row_count,
            status="PASSED",
        )
        db.add(run)
        await db.flush()

        if row_count == 0:
            return await DataQualityService._finalize_empty_run(
                db=db,
                run=run,
                symbol=symbol,
                rule_id="DQ-VOL-00",
                rule_name="Dataset Minimum Row Count",
                message=f"No stored klines found for {symbol} {timeframe}. Ingest market data to populate dataset.",
                start_time=start_time,
                commit=commit,
            )

        ctx = KlineDQContext(
            run_id=run.id,
            symbol=symbol,
            timeframe=timeframe,
            klines=klines,
            now_utc=datetime.now(timezone.utc).replace(tzinfo=None),
            expected_delta=get_interval_delta(timeframe),
        )
        results = evaluate_kline_rules(ctx)
        await DataQualityService._finalize_run_results(
            db=db, run=run, symbol=symbol, results=results, start_time=start_time, commit=commit
        )

        logger.info(
            f"Evaluated data quality [{run.check_mode}] for {symbol} {timeframe}: "
            f"{run.rules_passed}/{run.total_rules_evaluated} rules passed ({run.status})."
        )
        return run

    @staticmethod
    async def evaluate_agg_trades(
        db: AsyncSession,
        symbol: str,
        trades: List[Dict[str, Any]],
        check_mode: str = "STREAM",
        commit: bool = True,
    ) -> DataQualityRun:
        """Evaluate Silver aggregate trade schema, uniqueness, sequence continuity, and temporal validity."""
        start_time = datetime.now(timezone.utc)
        symbol = symbol.upper()
        row_count = len(trades)

        run = DataQualityRun(
            dataset_name=f"silver_agg_trades_{symbol.lower()}",
            check_mode=check_mode.upper(),
            symbol=symbol,
            timeframe="tick",
            run_timestamp=start_time.replace(tzinfo=None),
            evaluated_row_count=row_count,
            status="PASSED",
        )
        db.add(run)
        await db.flush()

        if row_count == 0:
            return await DataQualityService._finalize_empty_run(
                db=db,
                run=run,
                symbol=symbol,
                rule_id="DQ-TRD-VOL-00",
                rule_name="Aggregate Trades Minimum Row Count",
                message=f"No aggregate trades provided for {symbol}.",
                start_time=start_time,
                commit=commit,
            )

        now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
        results: List[DataQualityResult] = []

        # 1. DQ-TRD-SCH-01: Schema, positive price, non-negative qty, valid timestamp
        sch_failures = 0
        valid_trades: List[tuple[int, datetime]] = []
        for t in trades:
            try:
                aid = int(t["agg_trade_id"])
                price = float(t["price"])
                qty = float(t["quantity"])
                tdt = _parse_naive_utc(t.get("trade_time"))
                if aid < 0 or not math.isfinite(price) or price <= 0 or not math.isfinite(qty) or qty < 0 or tdt is None:
                    sch_failures += 1
                else:
                    valid_trades.append((aid, tdt))
            except Exception:
                sch_failures += 1

        results.append(DataQualityResult(
            run_id=run.id,
            rule_id="DQ-TRD-SCH-01",
            rule_name="Aggregate Trade Schema & Geometry Validity",
            category="SCHEMA",
            severity="CRITICAL",
            status="PASS" if sch_failures == 0 else "FAIL",
            failed_records_count=sch_failures,
            message="All aggregate trades satisfy schema and price/qty bounds." if sch_failures == 0 else f"{sch_failures} trades violate schema or numeric bounds.",
        ))

        # 2. DQ-TRD-UNI-01: Unique (symbol, agg_trade_id)
        seen_ids: set[int] = set()
        dup_samples = []
        for aid, _ in valid_trades:
            if aid in seen_ids:
                if len(dup_samples) < 3:
                    dup_samples.append({"agg_trade_id": aid})
            else:
                seen_ids.add(aid)
        dup_count = len(valid_trades) - len(seen_ids)
        results.append(DataQualityResult(
            run_id=run.id,
            rule_id="DQ-TRD-UNI-01",
            rule_name="Unique Aggregate Trade ID (symbol, agg_trade_id)",
            category="INTEGRITY",
            severity="CRITICAL",
            status="PASS" if dup_count == 0 else "FAIL",
            failed_records_count=dup_count,
            sample_failures=json.dumps(dup_samples) if dup_samples else None,
            message="All aggregate trade IDs are unique." if dup_count == 0 else f"{dup_count} duplicate agg_trade_id records detected.",
        ))

        # 3. DQ-TRD-GAP-01: Sequence continuity (curr_id - prev_id == 1)
        sorted_ids = sorted(seen_ids)
        gap_ranges = []
        missing_trades_total = 0
        for i in range(1, len(sorted_ids)):
            diff = sorted_ids[i] - sorted_ids[i - 1]
            if diff > 1:
                missing_trades_total += (diff - 1)
                if len(gap_ranges) < 5:
                    gap_ranges.append({
                        "from_id": sorted_ids[i - 1] + 1,
                        "to_id": sorted_ids[i] - 1,
                        "missing_count": diff - 1,
                    })
        results.append(DataQualityResult(
            run_id=run.id,
            rule_id="DQ-TRD-GAP-01",
            rule_name="Aggregate Trade ID Sequence Continuity",
            category="CONSISTENCY",
            severity="WARNING",
            status="PASS" if missing_trades_total == 0 else "FAIL",
            failed_records_count=missing_trades_total,
            sample_failures=json.dumps(gap_ranges) if gap_ranges else None,
            message="Zero agg_trade_id sequence gaps detected." if missing_trades_total == 0 else f"{missing_trades_total} missing agg_trade_id sequence numbers across {len(gap_ranges)} gap(s).",
        ))

        # 4. DQ-TRD-FUT-01: Temporal validity (trade_time <= now_utc + 5m)
        future_count = sum(1 for _, tdt in valid_trades if tdt > (now_utc + timedelta(minutes=5)))
        results.append(DataQualityResult(
            run_id=run.id,
            rule_id="DQ-TRD-FUT-01",
            rule_name="Trade Timestamp Temporal Validity",
            category="CONSISTENCY",
            severity="CRITICAL",
            status="PASS" if future_count == 0 else "FAIL",
            failed_records_count=future_count,
            message="Zero trades have future timestamps." if future_count == 0 else f"{future_count} trades have future timestamps.",
        ))

        return await DataQualityService._finalize_run_results(
            db=db, run=run, symbol=symbol, results=results, start_time=start_time, commit=commit
        )

    @staticmethod
    async def evaluate_exchange_tickers(
        db: AsyncSession,
        venue: str,
        instrument_id: str,
        tickers: List[Dict[str, Any]],
        check_mode: str = "STREAM",
        commit: bool = True,
    ) -> DataQualityRun:
        """Validate multi-venue ticker provenance, quote currency, duplicates, and bid/ask spread."""
        start_time = datetime.now(timezone.utc)
        venue_low = venue.strip().lower()
        inst_up = instrument_id.strip().upper()
        row_count = len(tickers)

        run = DataQualityRun(
            dataset_name=f"silver_tickers_{venue_low}_{inst_up.lower()}",
            check_mode=check_mode.upper(),
            symbol=inst_up.replace("-", ""),
            timeframe="tick",
            run_timestamp=start_time.replace(tzinfo=None),
            evaluated_row_count=row_count,
            status="PASSED",
        )
        db.add(run)
        await db.flush()

        if row_count == 0:
            return await DataQualityService._finalize_empty_run(
                db=db,
                run=run,
                symbol=inst_up,
                rule_id="DQ-TKR-VOL-00",
                rule_name="Exchange Ticker Minimum Row Count",
                message=f"No ticker events provided for {venue_low}:{inst_up}.",
                start_time=start_time,
                commit=commit,
            )

        prov_failures = 0
        quote_failures = 0
        spread_failures = 0
        seen_ids: set[str] = set()
        dup_failures = 0
        for t in tickers:
            t_venue = str(t.get("venue") or "").lower()
            t_inst = str(t.get("instrument_id") or "").upper()
            t_quote = str(t.get("quote_asset") or "").upper()
            t_ptype = str(t.get("price_type") or "")
            if not t_venue or not t_inst or not t_ptype:
                prov_failures += 1
            if not t_quote or (inst_up.endswith("-USD") and t_quote == "USDT"):
                quote_failures += 1
            eid = str(t.get("event_id") or "")
            if eid:
                if eid in seen_ids:
                    dup_failures += 1
                else:
                    seen_ids.add(eid)
            price = t.get("price")
            bid = t.get("best_bid")
            ask = t.get("best_ask")
            if price is None or float(price) <= 0 or (bid is not None and ask is not None and float(bid) > float(ask)):
                spread_failures += 1

        results = [
            DataQualityResult(
                run_id=run.id,
                rule_id="DQ-TKR-PRV-01",
                rule_name="Multi-Venue Ticker Source Identity",
                category="PROVENANCE",
                severity="ERROR",
                status="PASS" if prov_failures == 0 else "FAIL",
                failed_records_count=prov_failures,
                message="All tickers include venue, instrument_id, and price_type." if prov_failures == 0 else f"{prov_failures} tickers lack provenance.",
            ),
            DataQualityResult(
                run_id=run.id,
                rule_id="DQ-TKR-CUR-01",
                rule_name="Ticker Quote Currency Isolation (USD vs USDT)",
                category="INTEGRITY",
                severity="CRITICAL",
                status="PASS" if quote_failures == 0 else "FAIL",
                failed_records_count=quote_failures,
                message="Quote currency matches native instrument." if quote_failures == 0 else f"{quote_failures} tickers have invalid/conflated quote_asset.",
            ),
            DataQualityResult(
                run_id=run.id,
                rule_id="DQ-TKR-UNI-01",
                rule_name="Ticker Event ID Uniqueness",
                category="INTEGRITY",
                severity="CRITICAL",
                status="PASS" if dup_failures == 0 else "FAIL",
                failed_records_count=dup_failures,
                message="All ticker event IDs are unique." if dup_failures == 0 else f"{dup_failures} duplicate ticker event IDs found.",
            ),
            DataQualityResult(
                run_id=run.id,
                rule_id="DQ-TKR-FIN-01",
                rule_name="Ticker Price Positivity & Bid <= Ask",
                category="INTEGRITY",
                severity="CRITICAL",
                status="PASS" if spread_failures == 0 else "FAIL",
                failed_records_count=spread_failures,
                message="All ticker prices > 0 and bid <= ask." if spread_failures == 0 else f"{spread_failures} tickers violate price or bid/ask bounds.",
            ),
        ]
        return await DataQualityService._finalize_run_results(
            db=db, run=run, symbol=inst_up, results=results, start_time=start_time, commit=commit
        )

    @staticmethod
    async def get_overview_metrics(db: AsyncSession, check_mode: Optional[str] = None) -> Dict[str, Any]:
        """Aggregate data quality metrics from latest run per (symbol, timeframe)."""
        base_stmt = select(DataQualityRun)
        if check_mode:
            base_stmt = base_stmt.where(DataQualityRun.check_mode == check_mode.upper())
        base_stmt = base_stmt.order_by(DataQualityRun.run_timestamp.desc(), DataQualityRun.id.desc())

        all_runs = (await db.execute(base_stmt)).scalars().all()
        latest_by_key: Dict[tuple[str, str], DataQualityRun] = {}
        for r in all_runs:
            key = (r.symbol, r.timeframe)
            if key not in latest_by_key:
                latest_by_key[key] = r
        latest_runs = list(latest_by_key.values())

        total_rules = sum(r.total_rules_evaluated for r in latest_runs)
        passed_rules = sum(r.rules_passed for r in latest_runs)
        failed_rules = sum(r.rules_failed for r in latest_runs)
        pass_rate = (passed_rules / total_rules * 100.0) if total_rules > 0 else 0.0

        return {
            "total_active_suites": len(latest_runs),
            "total_rules_evaluated": total_rules,
            "passed_rules": passed_rules,
            "failed_rules": failed_rules,
            "pass_rate_pct": round(pass_rate, 1),
            "healthy_suites_count": sum(1 for r in latest_runs if r.status == "PASSED"),
            "warning_suites_count": sum(1 for r in latest_runs if r.status == "WARNING"),
            "failed_suites_count": sum(1 for r in latest_runs if r.status == "FAILED"),
        }

    @staticmethod
    async def get_lineage_graph(db: AsyncSession, dataset_filter: str | None = None) -> Dict[str, Any]:
        """Return real persisted Medallion lineage graph backed by DataCatalogEntry and DataLineageEdge."""
        return await GovernanceService.get_lineage_graph(db, dataset_filter=dataset_filter)
