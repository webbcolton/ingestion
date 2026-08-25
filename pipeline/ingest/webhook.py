"""Aircall webhook listener.

This is the ONLY source of SMS history. Aircall exposes no batch or historical
endpoint for messages, so anything not captured here is permanently lost — at
~25,000 messages/month that is ~5,900 lost per week the listener is down.

Design consequence: every payload is written to `webhook_events` verbatim BEFORE
any parsing is attempted. If projection into the typed tables throws, the raw
event still persists and can be replayed with `reprocess`.

Run:  uvicorn pipeline.ingest.webhook:app --host 0.0.0.0 --port 8080
Expose: cloudflared tunnel --url http://localhost:8080
"""
from __future__ import annotations

import hmac
import json

from fastapi import FastAPI, Header, HTTPException, Request

from pipeline.config import settings
from pipeline.db import connect
from pipeline.util import from_unix, log, setup_logging, to_e164

setup_logging()
app = FastAPI(title="Aircall ingest webhook")

MESSAGE_EVENTS = {"message.received", "message.sent", "message.status_updated"}
CALL_EVENTS = {"call.created", "call.answered", "call.ended", "call.tagged"}

UPSERT_MESSAGE = """
INSERT INTO messages (
    id, direction, raw_digits, e164, body, media_count, status, number_id,
    agent_name, sent_at, source, raw
) VALUES (
    %(id)s, %(direction)s, %(raw_digits)s, %(e164)s, %(body)s, %(media_count)s,
    %(status)s, %(number_id)s, %(agent_name)s, %(sent_at)s, 'aircall_webhook', %(raw)s
)
ON CONFLICT (id) DO UPDATE SET
    status = EXCLUDED.status,
    body = COALESCE(EXCLUDED.body, messages.body),
    raw = EXCLUDED.raw
"""


def _project_message(conn, payload: dict) -> None:
    msg = payload.get("data") or {}
    number = msg.get("number") or {}
    raw_digits = msg.get("raw_digits") or msg.get("from") or msg.get("to")
    direction = msg.get("direction")
    if direction not in ("inbound", "outbound"):
        direction = "inbound" if payload.get("event") == "message.received" else "outbound"

    row = {
        "id": str(msg.get("id") or msg.get("sid") or payload.get("resource_id")),
        "direction": direction,
        "raw_digits": raw_digits,
        "e164": to_e164(raw_digits),
        "body": msg.get("body") or msg.get("content"),
        "media_count": len(msg.get("media") or msg.get("attachments") or []),
        "status": msg.get("status"),
        "number_id": number.get("id"),
        "agent_name": (msg.get("user") or {}).get("name"),
        "sent_at": from_unix(msg.get("sent_at") or msg.get("created_at"))
        or from_unix(payload.get("timestamp")),
        "raw": json.dumps(msg),
    }
    if row["id"] in (None, "None"):
        raise ValueError("message payload carried no usable id")
    with conn.cursor() as cur:
        cur.execute(UPSERT_MESSAGE, row)


def _project_call(conn, payload: dict) -> None:
    # Calls are also backfillable via the REST API, so the webhook only needs to
    # keep recent rows warm. Reuse the same parser the backfill uses.
    from pipeline.ingest.calls import UPSERT, parse_call

    data = payload.get("data") or {}
    if not data.get("id"):
        raise ValueError("call payload carried no id")
    with conn.cursor() as cur:
        cur.execute(UPSERT, parse_call(data))


@app.post("/aircall/webhook")
async def receive(request: Request, x_aircall_signature: str | None = Header(default=None)):
    body = await request.body()

    # Shared-secret check. Aircall signs with the token configured on the webhook;
    # when no token is configured locally we accept and log, so dev is not blocked.
    if settings.aircall_webhook_token:
        expected = settings.aircall_webhook_token
        provided = x_aircall_signature or request.query_params.get("token", "")
        if not hmac.compare_digest(expected, provided):
            raise HTTPException(status_code=401, detail="bad webhook signature")

    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        payload = {"_unparseable": body.decode("utf-8", errors="replace")}

    event = payload.get("event")
    resource = payload.get("resource")

    # Persist raw FIRST. A projection bug must never cost us a message.
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """INSERT INTO webhook_events (event, resource, payload)
                   VALUES (%s, %s, %s) RETURNING id""",
                (event, resource, json.dumps(payload)),
            )
            event_id = cur.fetchone()["id"]

        error = None
        try:
            if event in MESSAGE_EVENTS:
                _project_message(conn, payload)
            elif event in CALL_EVENTS:
                _project_call(conn, payload)
        except Exception as exc:  # noqa: BLE001
            error = f"{type(exc).__name__}: {exc}"
            log.error("projection failed for event %s (%s): %s", event_id, event, error)

        with conn.cursor() as cur:
            cur.execute(
                "UPDATE webhook_events SET processed = %s, process_error = %s WHERE id = %s",
                (error is None, error, event_id),
            )

    return {"ok": True, "event_id": event_id}


@app.get("/health")
def health():
    with connect() as conn, conn.cursor() as cur:
        cur.execute(
            """SELECT count(*) AS total,
                      count(*) FILTER (WHERE NOT processed) AS unprocessed,
                      max(received_at) AS last_event
               FROM webhook_events"""
        )
        return {"ok": True, **cur.fetchone()}


@app.post("/admin/reprocess")
def reprocess(limit: int = 500):
    """Replay events whose projection failed, after a parser fix."""
    fixed = failed = 0
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """SELECT id, event, payload FROM webhook_events
                   WHERE NOT processed ORDER BY received_at LIMIT %s""",
                (limit,),
            )
            rows = cur.fetchall()
        for row in rows:
            error = None
            try:
                if row["event"] in MESSAGE_EVENTS:
                    _project_message(conn, row["payload"])
                elif row["event"] in CALL_EVENTS:
                    _project_call(conn, row["payload"])
            except Exception as exc:  # noqa: BLE001
                error = f"{type(exc).__name__}: {exc}"
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE webhook_events SET processed = %s, process_error = %s WHERE id = %s",
                    (error is None, error, row["id"]),
                )
            fixed += error is None
            failed += error is not None
    return {"reprocessed": len(rows), "fixed": fixed, "still_failing": failed}
