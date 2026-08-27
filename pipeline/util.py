"""Shared helpers: phone normalization, time windows, logging."""
from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

import phonenumbers

log = logging.getLogger("pipeline")


def setup_logging(level: str = "INFO") -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)-7s %(name)s | %(message)s",
    )


def to_e164(raw: str | None, default_region: str = "US") -> str | None:
    """Normalize a phone number to E.164. This is the join key between Aircall
    communications and HubSpot contacts, so it must be applied consistently on
    both sides or nothing matches."""
    if not raw:
        return None
    candidate = str(raw).strip()
    if not candidate:
        return None
    try:
        parsed = phonenumbers.parse(candidate, default_region)
    except phonenumbers.NumberParseException:
        digits = "".join(ch for ch in candidate if ch.isdigit())
        if len(digits) == 10:
            return f"+1{digits}"
        if len(digits) == 11 and digits.startswith("1"):
            return f"+{digits}"
        return None
    if not phonenumbers.is_valid_number(parsed):
        return None
    return phonenumbers.format_number(parsed, phonenumbers.PhoneNumberFormat.E164)


def utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    return dt.astimezone(UTC) if dt.tzinfo else dt.replace(tzinfo=UTC)


def from_unix(ts: int | float | None) -> datetime | None:
    if ts in (None, 0):
        return None
    return datetime.fromtimestamp(float(ts), tz=UTC)


def blank_to_none(v):
    """Normalise a HubSpot property value so Postgres will accept it.

    HubSpot returns "" for an unset property rather than omitting the key.
    Postgres rejects "" for any typed column -- timestamptz, numeric, bigint --
    and because the ingest loops have no per-record error handling, one such
    record aborts an entire sync.

    Note that the common `a or b` fallback does not protect against this: it
    correctly falls through when the first value is blank, but evaluates to ""
    when both are, so wrap the whole expression rather than trusting the `or`.
    """
    if v is None:
        return None
    v = str(v).strip()
    return v or None


def windows(start: datetime, end: datetime, days: int = 7):
    """Yield [from, to) chunks. The backfill checkpoints per window so an
    interrupted run resumes at window granularity instead of starting over."""
    cursor = utc(start)
    end = utc(end)
    step = timedelta(days=days)
    while cursor < end:
        stop = min(cursor + step, end)
        yield cursor, stop
        cursor = stop
