"""Transcription via ElevenLabs Scribe v2.

Diarization is the reason this engine was chosen: attributing a complaint to the
customer rather than the agent is the entire point of the analysis. Scribe also
returns entity spans, which feed the redaction layer directly.

Calls shorter than `min_call_seconds` are skipped UNLESS they are voicemails —
short voicemails routinely carry the clearest statement of a problem.
"""
from __future__ import annotations

import json

import click
import httpx
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from pipeline.config import settings
from pipeline.db import connect, fetch_all
from pipeline.privacy.redact import redact
from pipeline.util import log, setup_logging

COST_PER_HOUR = 0.22  # Scribe v2 list price, used for local cost accounting


class ScribeClient:
    def __init__(self) -> None:
        if not settings.elevenlabs_api_key:
            raise RuntimeError("ELEVENLABS_API_KEY is not set")
        self._client = httpx.Client(
            base_url=settings.elevenlabs_base_url,
            headers={"xi-api-key": settings.elevenlabs_api_key},
            timeout=httpx.Timeout(600.0, connect=15.0),
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    @retry(
        retry=retry_if_exception_type((httpx.TransportError, httpx.HTTPStatusError)),
        wait=wait_exponential(multiplier=2, min=4, max=120),
        stop=stop_after_attempt(4),
        reraise=True,
    )
    def transcribe(self, audio_path: str) -> dict:
        with open(audio_path, "rb") as fh:
            resp = self._client.post(
                "/speech-to-text",
                files={"file": (audio_path.split("/")[-1], fh, "audio/mpeg")},
                data={
                    "model_id": settings.scribe_model_id,
                    "diarize": "true",
                    "num_speakers": "2",
                    "tag_audio_events": "true",
                    "timestamps_granularity": "word",
                },
            )
        resp.raise_for_status()
        return resp.json()


def to_utterances(payload: dict) -> list[dict]:
    """Collapse Scribe's word-level output into speaker turns.

    Speaker role is assigned by the caller (agent vs customer) from call
    direction; Scribe only tells us speaker_0 / speaker_1.
    """
    words = payload.get("words") or []
    if not words:
        text = payload.get("text", "")
        return [{"speaker": "unknown", "start": 0, "end": None, "text": text}] if text else []

    turns: list[dict] = []
    for w in words:
        if w.get("type") not in (None, "word", "spacing"):
            continue
        speaker = w.get("speaker_id") or w.get("speaker") or "unknown"
        token = w.get("text", "")
        if turns and turns[-1]["speaker"] == speaker:
            turns[-1]["text"] += token
            turns[-1]["end"] = w.get("end", turns[-1]["end"])
        else:
            turns.append(
                {
                    "speaker": speaker,
                    "start": w.get("start"),
                    "end": w.get("end"),
                    "text": token,
                }
            )
    for t in turns:
        t["text"] = t["text"].strip()
    return [t for t in turns if t["text"]]


def assign_roles(utterances: list[dict], direction: str | None) -> list[dict]:
    """Label speakers AGENT / CUSTOMER.

    Heuristic: on an inbound call the customer speaks first; on an outbound call
    the agent does. Imperfect, which is why `label/` also gets the raw speaker id
    and why diarization quality is on the Phase 2 verification checklist.
    """
    if not utterances:
        return utterances
    first = utterances[0]["speaker"]
    first_role = "CUSTOMER" if direction == "inbound" else "AGENT"
    other_role = "AGENT" if first_role == "CUSTOMER" else "CUSTOMER"
    for u in utterances:
        u["role"] = first_role if u["speaker"] == first else other_role
    return utterances


def render(utterances: list[dict]) -> str:
    out = []
    for u in utterances:
        stamp = f"{float(u['start']):.0f}s" if u.get("start") is not None else "?"
        out.append(f"[{stamp}] {u.get('role', u['speaker'])}: {u['text']}")
    return "\n".join(out)


PENDING = """
SELECT c.id, c.direction, c.duration, c.recording_path, c.is_voicemail
FROM calls c
LEFT JOIN transcripts t ON t.call_id = c.id
WHERE c.recording_path IS NOT NULL
  AND t.call_id IS NULL
  AND (c.duration >= %s OR c.is_voicemail)
ORDER BY c.started_at DESC
LIMIT %s
"""

UPSERT = """
INSERT INTO transcripts (call_id, engine, language, utterances, full_text,
                         redacted_text, entities, audio_seconds, cost_usd)
VALUES (%(call_id)s, %(engine)s, %(language)s, %(utterances)s, %(full_text)s,
        %(redacted_text)s, %(entities)s, %(audio_seconds)s, %(cost_usd)s)
ON CONFLICT (call_id) DO UPDATE SET
    utterances = EXCLUDED.utterances, full_text = EXCLUDED.full_text,
    redacted_text = EXCLUDED.redacted_text, entities = EXCLUDED.entities,
    fetched_at = now()
"""


@click.command()
@click.option("--limit", default=500, help="Max calls to transcribe this run.")
@click.option("--dry-run", is_flag=True, help="Show what would be transcribed and the cost.")
def main(limit: int, dry_run: bool) -> None:
    setup_logging()
    pending = fetch_all(PENDING, (settings.min_call_seconds, limit))
    if not pending:
        log.info("nothing to transcribe")
        return

    hours = sum((p["duration"] or 0) for p in pending) / 3600
    log.info(
        "%d calls pending (%.1f audio hours, ~$%.2f at $%.2f/hr)",
        len(pending), hours, hours * COST_PER_HOUR, COST_PER_HOUR,
    )
    if dry_run:
        return

    known = _known_names()
    ok = failed = 0
    with ScribeClient() as scribe, connect() as conn:
        for call in pending:
            try:
                payload = scribe.transcribe(call["recording_path"])
                utterances = assign_roles(to_utterances(payload), call["direction"])
                full = render(utterances)
                entities = payload.get("entities") or []
                seconds = call["duration"] or 0
                with conn.cursor() as cur:
                    cur.execute(
                        UPSERT,
                        {
                            "call_id": call["id"],
                            "engine": settings.scribe_model_id,
                            "language": payload.get("language_code"),
                            "utterances": json.dumps(utterances),
                            "full_text": full,
                            "redacted_text": redact(
                                full, entities=entities, known_names=known
                            ).text,
                            "entities": json.dumps(entities),
                            "audio_seconds": seconds,
                            "cost_usd": round(seconds / 3600 * COST_PER_HOUR, 6),
                        },
                    )
                ok += 1
            except Exception as exc:  # noqa: BLE001
                failed += 1
                log.error("transcription failed for call %s: %s", call["id"], exc)
                with conn.cursor() as cur:
                    cur.execute(
                        """INSERT INTO work_state (job, key, status, error)
                           VALUES ('transcribe', %s, 'error', %s)
                           ON CONFLICT (job, key) DO UPDATE SET
                               status = 'error', error = EXCLUDED.error,
                               completed_at = now()""",
                        (str(call["id"]), str(exc)),
                    )
    log.info("transcribed %d, failed %d", ok, failed)


def _known_names() -> list[str]:
    rows = fetch_all(
        """SELECT DISTINCT n FROM (
               SELECT unnest(ARRAY[first_name, last_name]) AS n FROM hubspot_contacts
           ) s WHERE n IS NOT NULL AND length(n) > 2"""
    )
    return [r["n"] for r in rows]


if __name__ == "__main__":
    main()
