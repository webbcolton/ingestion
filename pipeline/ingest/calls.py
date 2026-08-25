"""Backfill Aircall calls and their recordings.

Recording URLs expire ~10 minutes after issue, so audio is downloaded in the
same loop iteration that reads the call. Progress is checkpointed per time
window in `work_state`, making an interrupted run resumable.
"""
from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import click

from pipeline.config import settings
from pipeline.db import connect, fetch_all
from pipeline.ingest.aircall_client import AircallClient
from pipeline.util import from_unix, log, setup_logging, to_e164, windows

UPSERT = """
INSERT INTO calls (
    id, direction, status, missed_call_reason, started_at, answered_at, ended_at,
    duration, raw_digits, e164, agent_id, agent_name, agent_email, number_id,
    number_name, number_digits, tags, has_recording, is_voicemail, raw
) VALUES (
    %(id)s, %(direction)s, %(status)s, %(missed_call_reason)s, %(started_at)s,
    %(answered_at)s, %(ended_at)s, %(duration)s, %(raw_digits)s, %(e164)s,
    %(agent_id)s, %(agent_name)s, %(agent_email)s, %(number_id)s, %(number_name)s,
    %(number_digits)s, %(tags)s, %(has_recording)s, %(is_voicemail)s, %(raw)s
)
ON CONFLICT (id) DO UPDATE SET
    status = EXCLUDED.status,
    ended_at = EXCLUDED.ended_at,
    duration = EXCLUDED.duration,
    tags = EXCLUDED.tags,
    has_recording = EXCLUDED.has_recording,
    is_voicemail = EXCLUDED.is_voicemail,
    raw = EXCLUDED.raw
"""


def parse_call(c: dict) -> dict:
    contact = c.get("contact") or {}
    user = c.get("user") or {}
    number = c.get("number") or {}
    raw_digits = c.get("raw_digits") or contact.get("phone_numbers", [{}])[0].get("value")
    answered = from_unix(c.get("answered_at"))
    # A call with a recording but no answer is a voicemail. You flagged these as
    # carrying real issue signal, so they survive the <30s filter later.
    is_voicemail = bool(c.get("voicemail")) or (
        answered is None and bool(c.get("recording"))
    )
    return {
        "id": c["id"],
        "direction": c.get("direction"),
        "status": c.get("status"),
        "missed_call_reason": c.get("missed_call_reason"),
        "started_at": from_unix(c.get("started_at")),
        "answered_at": answered,
        "ended_at": from_unix(c.get("ended_at")),
        "duration": c.get("duration"),
        "raw_digits": raw_digits,
        "e164": to_e164(raw_digits),
        "agent_id": user.get("id"),
        "agent_name": user.get("name"),
        "agent_email": user.get("email"),
        "number_id": number.get("id"),
        "number_name": number.get("name"),
        "number_digits": number.get("digits"),
        "tags": json.dumps(c.get("tags") or []),
        "has_recording": bool(c.get("recording")),
        "is_voicemail": is_voicemail,
        "raw": json.dumps(c),
    }


def _download(client: AircallClient, call: dict, url: str) -> tuple[str | None, str | None]:
    settings.recordings_dir.mkdir(parents=True, exist_ok=True)
    dest = settings.recordings_dir / f"{call['id']}.mp3"
    if dest.exists() and dest.stat().st_size > 0:
        return str(dest), None
    try:
        written = client.download_recording(url, dest)
        if written == 0:
            dest.unlink(missing_ok=True)
            return None, "empty recording body"
        return str(dest), None
    except Exception as exc:  # noqa: BLE001 - recorded per call, never fatal
        dest.unlink(missing_ok=True)
        return None, f"{type(exc).__name__}: {exc}"


@click.command()
@click.option("--days", default=180, help="How far back to backfill (Aircall keeps ~6 months).")
@click.option("--window-days", default=7, help="Checkpoint granularity.")
@click.option("--skip-recordings", is_flag=True, help="Metadata only.")
@click.option("--resume/--no-resume", default=True, help="Skip windows already marked done.")
def main(days: int, window_days: int, skip_recordings: bool, resume: bool) -> None:
    setup_logging()
    end = datetime.now(UTC)
    start = end - timedelta(days=days)

    done: set[str] = set()
    if resume:
        done = {
            r["key"]
            for r in fetch_all(
                "SELECT key FROM work_state WHERE job = 'calls_backfill' AND status = 'done'"
            )
        }

    totals = {"calls": 0, "recordings": 0, "rec_errors": 0, "windows": 0}

    with AircallClient() as client, connect() as conn:
        for w_start, w_end in windows(start, end, window_days):
            key = f"{w_start:%Y%m%d}-{w_end:%Y%m%d}"
            if key in done:
                log.info("window %s already done, skipping", key)
                continue

            seen = recs = errs = 0
            try:
                for raw_call in client.iter_calls(w_start, w_end):
                    row = parse_call(raw_call)
                    with conn.cursor() as cur:
                        cur.execute(UPSERT, row)
                    seen += 1

                    url = raw_call.get("recording")
                    if url and not skip_recordings:
                        path, err = _download(client, row, url)
                        with conn.cursor() as cur:
                            cur.execute(
                                """UPDATE calls SET recording_path = %s,
                                       recording_fetched_at = now(), recording_error = %s
                                   WHERE id = %s""",
                                (path, err, row["id"]),
                            )
                        if path:
                            recs += 1
                        else:
                            errs += 1
                            log.warning("recording failed for call %s: %s", row["id"], err)

                _checkpoint(conn, key, "done", seen, recs, errs, None)
                log.info("window %s: %d calls, %d recordings, %d errors", key, seen, recs, errs)
            except Exception as exc:  # noqa: BLE001
                _checkpoint(conn, key, "error", seen, recs, errs, str(exc))
                log.error("window %s failed after %d calls: %s", key, seen, exc)
                raise

            totals["calls"] += seen
            totals["recordings"] += recs
            totals["rec_errors"] += errs
            totals["windows"] += 1

    log.info("backfill complete: %s", totals)


def _checkpoint(conn, key, status, seen, recs, errs, error) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO work_state (job, key, status, detail, error)
               VALUES ('calls_backfill', %s, %s, %s, %s)
               ON CONFLICT (job, key) DO UPDATE SET
                   status = EXCLUDED.status, detail = EXCLUDED.detail,
                   error = EXCLUDED.error, completed_at = now()""",
            (key, status, json.dumps({"calls": seen, "recordings": recs, "errors": errs}), error),
        )


if __name__ == "__main__":
    main()
