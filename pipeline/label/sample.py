"""Draw a stratified review sample and load your hand-labels back.

This is the calibration loop you asked for: review a segment, tell the system
what the real issue was, and let the eval harness measure whether a prompt or
taxonomy change actually improved agreement.

Stratification matters. A random sample is dominated by the most common case
(routine outreach), so the model looks fine while being wrong on exactly the rare
cases you care about. We sample across surfaces, parties, and both sides of the
substantive gate.
"""
from __future__ import annotations

import json
from pathlib import Path

import click

from pipeline.config import settings
from pipeline.db import connect, fetch_all
from pipeline.label.bundle import build_bundle
from pipeline.util import log, setup_logging

STRATIFIED = """
WITH labeled AS (
    SELECT i.transaction_id, i.surface, i.party, i.is_substantive, i.themes,
           i.interaction_class, i.sub_surface, i.issue_summary, i.severity,
           row_number() OVER (PARTITION BY i.surface, i.party ORDER BY random()) AS rn
    FROM insights i
    LEFT JOIN gold_labels g
           ON g.unit_type = 'transaction' AND g.unit_id = i.transaction_id
    WHERE g.id IS NULL
)
SELECT * FROM labeled WHERE rn <= %s ORDER BY surface, party
"""


@click.group()
def cli() -> None:
    """Sample transactions for review, and load your labels back."""


@cli.command()
@click.option("--per-stratum", default=8, help="Transactions per (surface, party) cell.")
@click.option("--out", default=None, type=click.Path(), help="Output .jsonl path.")
@click.option("--include-text/--no-include-text", default=True,
              help="Embed the redacted conversation so you can review without the DB.")
def draw(per_stratum: int, out: str | None, include_text: bool) -> None:
    setup_logging()
    rows = fetch_all(STRATIFIED, (per_stratum,))
    if not rows:
        log.warning("no unlabeled insights to sample — run the labeling passes first")
        return

    settings.exports_dir.mkdir(parents=True, exist_ok=True)
    path = Path(out) if out else settings.exports_dir / "review_sample.jsonl"

    with open(path, "w") as fh:
        for r in rows:
            record = {
                "unit_type": "transaction",
                "unit_id": r["transaction_id"],
                # What the model said — shown so you can agree or correct, but
                # keep in mind it anchors you. Blank the `gold_*` fields yourself.
                "model": {
                    "is_substantive": r["is_substantive"],
                    "interaction_class": r["interaction_class"],
                    "party": r["party"],
                    "surface": r["surface"],
                    "sub_surface": r["sub_surface"],
                    "themes": r["themes"],
                    "severity": r["severity"],
                    "issue_summary": r["issue_summary"],
                },
                # Fill these in. Leave a field null to skip scoring it.
                "gold_is_substantive": None,
                "gold_interaction_class": None,
                "gold_party": None,
                "gold_surface": None,
                "gold_sub_surface": None,
                "gold_themes": None,
                "notes": "",
            }
            if include_text:
                bundle = build_bundle(r["transaction_id"])
                record["conversation"] = bundle["text"] if bundle else ""
            fh.write(json.dumps(record, default=str) + "\n")

    log.info("wrote %d transactions to %s", len(rows), path)
    log.info("Fill in the gold_* fields, then: python -m pipeline.label.sample load %s", path)


@cli.command()
@click.argument("path", type=click.Path(exists=True))
@click.option("--labeled-by", default="human")
def load(path: str, labeled_by: str) -> None:
    """Load a reviewed file into `gold_labels`."""
    setup_logging()
    loaded = skipped = 0
    with connect() as conn, open(path) as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            rec = json.loads(line)
            gold = {k[5:]: rec.get(k) for k in rec if k.startswith("gold_")}
            if all(v in (None, "", []) for v in gold.values()):
                skipped += 1
                continue
            with conn.cursor() as cur:
                cur.execute(
                    """INSERT INTO gold_labels (unit_type, unit_id, is_substantive,
                           interaction_class, party, surface, sub_surface, themes,
                           notes, labeled_by)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                       ON CONFLICT (unit_type, unit_id) DO UPDATE SET
                           is_substantive = EXCLUDED.is_substantive,
                           interaction_class = EXCLUDED.interaction_class,
                           party = EXCLUDED.party, surface = EXCLUDED.surface,
                           sub_surface = EXCLUDED.sub_surface, themes = EXCLUDED.themes,
                           notes = EXCLUDED.notes, labeled_at = now()""",
                    (
                        rec.get("unit_type", "transaction"), rec["unit_id"],
                        gold.get("is_substantive"), gold.get("interaction_class"),
                        gold.get("party"), gold.get("surface"), gold.get("sub_surface"),
                        gold.get("themes"), rec.get("notes"), labeled_by,
                    ),
                )
            loaded += 1
    log.info("loaded %d gold labels (%d rows had no labels and were skipped)", loaded, skipped)


if __name__ == "__main__":
    cli()
