"""Resource-bounded DuckDB analytical query engine over Parquet datasets with latency telemetry."""

from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
import threading
import time
from typing import Iterator, List, Dict, Any, Optional
import duckdb

from backend.app.core.config import settings
from backend.app.core.metrics import WAREHOUSE_QUERY_LATENCY

_DUCK_LOCK = threading.Lock()
_DUCK_STATS: Dict[str, Any] = {
    "query_count": 0,
    "error_count": 0,
    "last_query_ms": None,
    "avg_query_ms": None,
    "last_query_at": None,
    "_sum_ms": 0.0,
}


def get_duckdb_stats(data_root: Optional[Path] = None) -> Dict[str, Any]:
    """Return bounded DuckDB configuration, measured query telemetry, and temp dir size."""
    tmp_mb: Optional[float] = None
    if data_root is not None:
        duck_tmp = data_root / "tmp" / "duckdb"
        if duck_tmp.exists():
            total = sum(p.stat().st_size for p in duck_tmp.rglob("*") if p.is_file())
            tmp_mb = round(total / (1024 * 1024), 4)
        else:
            tmp_mb = 0.0
    with _DUCK_LOCK:
        return {
            "memory_limit": settings.resources.duckdb_memory_limit,
            "threads": int(settings.resources.duckdb_threads),
            "query_count": int(_DUCK_STATS["query_count"]),
            "error_count": int(_DUCK_STATS["error_count"]),
            "last_query_ms": _DUCK_STATS["last_query_ms"],
            "avg_query_ms": _DUCK_STATS["avg_query_ms"],
            "last_query_at": _DUCK_STATS["last_query_at"],
            "temp_dir_mb": tmp_mb,
        }


@contextmanager
def open_bounded_duckdb() -> Iterator[duckdb.DuckDBPyConnection]:
    """Open an ephemeral in-memory DuckDB connection constrained by profile budgets."""
    conn = duckdb.connect(database=":memory:")
    t0 = time.perf_counter()
    try:
        conn.execute(f"SET memory_limit='{settings.resources.duckdb_memory_limit}';")
        conn.execute(f"SET threads={int(settings.resources.duckdb_threads)};")
        yield conn
        elapsed_sec = max(0.0, time.perf_counter() - t0)
        elapsed_ms = round(elapsed_sec * 1000.0, 3)
        WAREHOUSE_QUERY_LATENCY.observe(elapsed_sec)
        with _DUCK_LOCK:
            _DUCK_STATS["query_count"] += 1
            _DUCK_STATS["_sum_ms"] += elapsed_ms
            _DUCK_STATS["last_query_ms"] = elapsed_ms
            _DUCK_STATS["avg_query_ms"] = round(_DUCK_STATS["_sum_ms"] / _DUCK_STATS["query_count"], 3)
            _DUCK_STATS["last_query_at"] = datetime.now(timezone.utc).isoformat()
    except Exception:
        with _DUCK_LOCK:
            _DUCK_STATS["error_count"] += 1
        raise
    finally:
        conn.close()


def query_parquet_glob(
    glob_pattern: str,
    sql_template: str,
    params: Optional[List[Any]] = None,
) -> List[Dict[str, Any]]:
    """Run a bounded DuckDB SQL query against Parquet files safely.

    `sql_template` should reference `{source}` which is substituted with `read_parquet(...)`.
    """
    resolved = str(Path(glob_pattern))
    with open_bounded_duckdb() as conn:
        query = sql_template.format(source=f"read_parquet('{resolved.replace(chr(92), '/')}', union_by_name=true)")
        rel = conn.execute(query, params or [])
        cols = [d[0] for d in rel.description] if rel.description else []
        rows = rel.fetchall()
        return [dict(zip(cols, r)) for r in rows]
