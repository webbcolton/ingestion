"""Two-pass labeling runner.

Pass 1 (triage) runs on every call and SMS thread and answers one question: is
there real product signal here? Pass 2 (deep) runs only on transactions that
pass 1 flagged, and produces the full insight record.

The split is both a quality and a cost decision. Threading SMS before triage
collapses ~25,000 messages into ~3,200 conversations, and gating the expensive
pass on `is_substantive` means the deep prompt only runs on the ~35% of
transactions that carry signal.
"""
from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor, as_completed

import click

from pipeline.config import settings
from pipeline.db import connect
from pipeline.label.bundle import (
    build_bundle,
    transactions_with_substantive_signal,
    untriaged_units,
)
from pipeline.label.prompts import (
    PROMPT_VERSION,
    deep_system_prompt,
    deep_user_prompt,
    triage_system_prompt,
    triage_user_prompt,
)
from pipeline.label.providers import get_provider
from pipeline.label.schema import validate_insight, validate_triage
from pipeline.label.validate import validate_verbatims
from pipeline.taxonomy import load_taxonomy
from pipeline.util import log, setup_logging

UPSERT_TRIAGE = """
INSERT INTO triage (comm_type, comm_id, is_substantive, interaction_class, party_hint,
                    surface_hint, one_line, confidence, model, prompt_version)
VALUES (%(comm_type)s, %(comm_id)s, %(is_substantive)s, %(interaction_class)s,
        %(party_hint)s, %(surface_hint)s, %(one_line)s, %(confidence)s, %(model)s,
        %(prompt_version)s)
ON CONFLICT (comm_type, comm_id) DO UPDATE SET
    is_substantive = EXCLUDED.is_substantive,
    interaction_class = EXCLUDED.interaction_class,
    party_hint = EXCLUDED.party_hint, surface_hint = EXCLUDED.surface_hint,
    one_line = EXCLUDED.one_line, confidence = EXCLUDED.confidence,
    model = EXCLUDED.model, prompt_version = EXCLUDED.prompt_version,
    created_at = now()
"""

UPSERT_INSIGHT = """
INSERT INTO insights (transaction_id, interaction_class, is_substantive, party, surface,
                      sub_surface, themes, issue_summary, transaction_summary, verbatims,
                      automation, severity, confidence, model, prompt_version,
                      taxonomy_version, occurred_at)
VALUES (%(transaction_id)s, %(interaction_class)s, %(is_substantive)s, %(party)s,
        %(surface)s, %(sub_surface)s, %(themes)s, %(issue_summary)s,
        %(transaction_summary)s, %(verbatims)s, %(automation)s, %(severity)s,
        %(confidence)s, %(model)s, %(prompt_version)s, %(taxonomy_version)s,
        %(occurred_at)s)
ON CONFLICT (transaction_id, prompt_version, taxonomy_version) DO UPDATE SET
    interaction_class = EXCLUDED.interaction_class,
    is_substantive = EXCLUDED.is_substantive, party = EXCLUDED.party,
    surface = EXCLUDED.surface, sub_surface = EXCLUDED.sub_surface,
    themes = EXCLUDED.themes, issue_summary = EXCLUDED.issue_summary,
    transaction_summary = EXCLUDED.transaction_summary, verbatims = EXCLUDED.verbatims,
    automation = EXCLUDED.automation, severity = EXCLUDED.severity,
    confidence = EXCLUDED.confidence, created_at = now()
"""


# --------------------------------------------------------------------- pass 1
def _triage_one(provider, unit: dict) -> dict | None:
    kind = "phone call" if unit["comm_type"] == "call" else "SMS thread"
    meta = {
        "direction": unit.get("direction"),
        "duration_seconds": unit.get("duration"),
        "voicemail": unit.get("is_voicemail"),
        "message_count": unit.get("message_count"),
    }
    try:
        raw = provider.complete_json(
            triage_system_prompt(),
            triage_user_prompt(kind, unit["text"], meta),
            max_tokens=512,
        )
    except Exception as exc:  # noqa: BLE001
        log.warning("triage failed for %s:%s — %s", unit["comm_type"], unit["comm_id"], exc)
        return None

    clean, report = validate_triage(raw)
    if not report.clean:
        log.debug("triage coercions on %s: %s", unit["comm_id"], report.coerced)
    return {
        **clean,
        "comm_type": unit["comm_type"],
        "comm_id": unit["comm_id"],
        "model": provider.name,
        "prompt_version": PROMPT_VERSION,
    }


def run_triage(limit: int, concurrency: int) -> dict:
    provider = get_provider()
    units = untriaged_units(limit)
    if not units:
        log.info("nothing to triage")
        return {"processed": 0, "substantive": 0, "failed": 0}

    log.info("triaging %d units with provider=%s", len(units), provider.name)
    stats = {"processed": 0, "substantive": 0, "failed": 0}

    with connect() as conn, ThreadPoolExecutor(max_workers=concurrency) as pool:
        futures = {pool.submit(_triage_one, provider, u): u for u in units}
        for fut in as_completed(futures):
            row = fut.result()
            if row is None:
                stats["failed"] += 1
                continue
            with conn.cursor() as cur:
                cur.execute(UPSERT_TRIAGE, row)
            stats["processed"] += 1
            stats["substantive"] += bool(row["is_substantive"])
    return stats


# --------------------------------------------------------------------- pass 2
def _deep_one(provider, transaction_id: str) -> tuple[dict | None, dict]:
    diag = {"transaction_id": transaction_id, "rejected_verbatims": 0}
    bundle = build_bundle(transaction_id)
    if not bundle:
        return None, {**diag, "skip": "no text"}

    try:
        raw = provider.complete_json(
            deep_system_prompt(), deep_user_prompt(bundle), max_tokens=4096
        )
    except Exception as exc:  # noqa: BLE001
        log.warning("deep pass failed for %s — %s", transaction_id, exc)
        return None, {**diag, "error": str(exc)}

    clean, report = validate_insight(raw)

    # Drop any quote that is not genuinely in the source. An unsupported issue is
    # worse than no issue, because it survives review.
    check = validate_verbatims(clean["verbatims"], bundle["text"])
    clean["verbatims"] = check.kept
    diag["rejected_verbatims"] = len(check.rejected)
    if check.rejected:
        log.debug(
            "%s: dropped %d fabricated verbatim(s)", transaction_id, len(check.rejected)
        )

    tax = load_taxonomy()
    return {
        **clean,
        "transaction_id": transaction_id,
        "themes": clean["themes"],
        "verbatims": json.dumps(clean["verbatims"]),
        "automation": json.dumps(clean["automation"]),
        "model": provider.name,
        "prompt_version": PROMPT_VERSION,
        "taxonomy_version": tax.version,
        "occurred_at": bundle.get("last_comm_at") or (bundle.get("crm") or {}).get("started_at"),
    }, {**diag, "coerced": report.coerced, "dropped": report.dropped}


def run_deep(limit: int, concurrency: int, transaction_ids: list[str] | None = None) -> dict:
    provider = get_provider()
    targets = transaction_ids or transactions_with_substantive_signal()
    targets = targets[:limit]
    if not targets:
        log.info("no transactions carry substantive signal — run triage first")
        return {"processed": 0, "failed": 0, "verbatims_rejected": 0}

    log.info("deep-analyzing %d transactions with provider=%s", len(targets), provider.name)
    stats = {"processed": 0, "failed": 0, "verbatims_rejected": 0}

    with connect() as conn, ThreadPoolExecutor(max_workers=concurrency) as pool:
        futures = {pool.submit(_deep_one, provider, t): t for t in targets}
        for fut in as_completed(futures):
            row, diag = fut.result()
            stats["verbatims_rejected"] += diag.get("rejected_verbatims", 0)
            if row is None:
                stats["failed"] += 1
                continue
            with conn.cursor() as cur:
                cur.execute(UPSERT_INSIGHT, row)
            stats["processed"] += 1
    return stats


# ----------------------------------------------------------------------- cli
@click.group()
def cli() -> None:
    """Run the labeling passes."""


@cli.command()
@click.option("--limit", default=5000)
@click.option("--concurrency", default=None, type=int)
def triage(limit: int, concurrency: int | None) -> None:
    setup_logging()
    stats = run_triage(limit, concurrency or settings.label_concurrency)
    if stats["processed"]:
        pct = stats["substantive"] / stats["processed"] * 100
        log.info(
            "triage: %d processed, %d substantive (%.1f%%), %d failed",
            stats["processed"], stats["substantive"], pct, stats["failed"],
        )


@cli.command()
@click.option("--limit", default=2000)
@click.option("--concurrency", default=None, type=int)
@click.option("--transaction", "transaction_ids", multiple=True, help="Specific ids.")
def deep(limit: int, concurrency: int | None, transaction_ids: tuple[str, ...]) -> None:
    setup_logging()
    stats = run_deep(
        limit, concurrency or settings.label_concurrency, list(transaction_ids) or None
    )
    log.info(
        "deep: %d processed, %d failed, %d fabricated verbatims dropped",
        stats["processed"], stats["failed"], stats["verbatims_rejected"],
    )


@cli.command(name="all")
@click.option("--limit", default=5000)
def run_all(limit: int) -> None:
    setup_logging()
    c = settings.label_concurrency
    t = run_triage(limit, c)
    log.info("triage done: %s", t)
    d = run_deep(limit, c)
    log.info("deep done: %s", d)


if __name__ == "__main__":
    cli()
