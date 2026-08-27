"""Skip database-backed tests cleanly when no database is available.

Without this, running `make test` before `make db-up migrate demo` produces eight
psycopg connection tracebacks that look like the install is broken. It isn't —
those tests simply need a seeded database. A skip with a clear reason says that;
a stack trace does not.
"""
from __future__ import annotations

import pytest


def _db_state() -> tuple[bool, str]:
    try:
        from pipeline.db import fetch_one
    except Exception as exc:  # noqa: BLE001
        return False, f"pipeline.db import failed: {exc}"

    try:
        fetch_one("SELECT 1 AS ok")
    except Exception:  # noqa: BLE001
        return False, "no database — run: make db-up migrate demo"

    try:
        row = fetch_one("SELECT count(*) AS n FROM transactions")
    except Exception:  # noqa: BLE001
        return False, "schema not applied — run: make migrate demo"

    if not row or not row["n"]:
        return False, "database is empty — run: make demo"
    return True, ""


DB_MODULES = ("test_aggregation", "test_transactions", "test_pipeline_smoke")

# Checked once per session, not once per test.
_CACHED: tuple[bool, str] | None = None


def pytest_runtest_setup(item) -> None:
    """Skip before the test body runs.

    Uses pytest_runtest_setup rather than adding a usefixtures marker during
    collection: fixture closures are computed at collection time, so a marker
    added in pytest_collection_modifyitems is silently ignored and the tests
    still fail with connection tracebacks.
    """
    global _CACHED
    if not any(m in item.nodeid for m in DB_MODULES):
        return
    if _CACHED is None:
        _CACHED = _db_state()
    ok, reason = _CACHED
    if not ok:
        pytest.skip(reason)
