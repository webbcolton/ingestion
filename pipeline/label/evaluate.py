"""Score model labels against your gold set.

This is the instrument for the calibration loop. Edit taxonomy.yaml or a prompt,
re-label the sample, run this, and see whether agreement moved. Without it,
prompt tuning is guesswork that feels productive.

Suggested bar before running a backfill: >=85% on `is_substantive` and `surface`.
Everything downstream filters on those two, so errors there contaminate every
theme, trend, and automation opportunity.
"""
from __future__ import annotations

import json
from collections import Counter, defaultdict

import click

from pipeline.db import connect, fetch_all
from pipeline.label.prompts import PROMPT_VERSION
from pipeline.taxonomy import load_taxonomy
from pipeline.util import log, setup_logging

PAIRED = """
SELECT g.unit_id,
       g.is_substantive AS g_sub, i.is_substantive AS m_sub,
       g.interaction_class AS g_class, i.interaction_class AS m_class,
       g.party AS g_party, i.party AS m_party,
       g.surface AS g_surface, i.surface AS m_surface,
       g.sub_surface AS g_subsurface, i.sub_surface AS m_subsurface,
       g.themes AS g_themes, i.themes AS m_themes,
       i.model, i.prompt_version, i.taxonomy_version
FROM gold_labels g
JOIN insights i ON i.transaction_id = g.unit_id
WHERE g.unit_type = 'transaction'
"""

FIELDS = [
    ("is_substantive", "g_sub", "m_sub"),
    ("interaction_class", "g_class", "m_class"),
    ("party", "g_party", "m_party"),
    ("surface", "g_surface", "m_surface"),
    ("sub_surface", "g_subsurface", "m_subsurface"),
]


def score(rows: list[dict]) -> dict:
    result: dict = {"n_units": len(rows), "fields": {}, "themes": {}, "confusion": {}}

    for name, gk, mk in FIELDS:
        pairs = [(r[gk], r[mk]) for r in rows if r[gk] is not None]
        if not pairs:
            result["fields"][name] = {"n": 0, "accuracy": None}
            continue
        correct = sum(1 for g, m in pairs if g == m)
        result["fields"][name] = {
            "n": len(pairs),
            "accuracy": round(correct / len(pairs), 3),
            "correct": correct,
        }
        confusion = Counter((str(g), str(m)) for g, m in pairs if g != m)
        if confusion:
            result["confusion"][name] = [
                {"gold": g, "model": m, "n": n}
                for (g, m), n in confusion.most_common(5)
            ]

    # Per-theme precision/recall. Themes are multi-label, so accuracy alone hides
    # the failure mode that matters: a theme the model never assigns.
    tp = defaultdict(int)
    fp = defaultdict(int)
    fn = defaultdict(int)
    for r in rows:
        if r["g_themes"] is None:
            continue
        gold, model = set(r["g_themes"] or []), set(r["m_themes"] or [])
        for t in gold & model:
            tp[t] += 1
        for t in model - gold:
            fp[t] += 1
        for t in gold - model:
            fn[t] += 1

    for theme in sorted(set(tp) | set(fp) | set(fn)):
        p = tp[theme] / (tp[theme] + fp[theme]) if (tp[theme] + fp[theme]) else 0.0
        r_ = tp[theme] / (tp[theme] + fn[theme]) if (tp[theme] + fn[theme]) else 0.0
        f1 = 2 * p * r_ / (p + r_) if (p + r_) else 0.0
        result["themes"][theme] = {
            "precision": round(p, 3), "recall": round(r_, 3), "f1": round(f1, 3),
            "tp": tp[theme], "fp": fp[theme], "fn": fn[theme],
        }

    gate = result["fields"]
    result["passes_gate"] = all(
        (gate.get(f, {}).get("accuracy") or 0) >= 0.85
        for f in ("is_substantive", "surface")
        if gate.get(f, {}).get("n")
    )
    return result


@click.command()
@click.option("--save/--no-save", default=True, help="Record this run in eval_runs.")
def main(save: bool) -> None:
    setup_logging()
    rows = fetch_all(PAIRED)
    if not rows:
        log.warning(
            "no paired gold/model labels. Draw a sample, label it, and load it:\n"
            "  python -m pipeline.label.sample draw\n"
            "  python -m pipeline.label.sample load data/exports/review_sample.jsonl"
        )
        return

    result = score(rows)
    tax = load_taxonomy()

    log.info("=== eval over %d labeled transactions ===", result["n_units"])
    for name, stats in result["fields"].items():
        if not stats["n"]:
            continue
        log.info("  %-18s %5.1f%%  (%d/%d)", name,
                 stats["accuracy"] * 100, stats["correct"], stats["n"])

    for field, pairs in result["confusion"].items():
        log.info("  confusions in %s:", field)
        for c in pairs:
            log.info("     gold=%-22s model=%-22s x%d", c["gold"], c["model"], c["n"])

    if result["themes"]:
        log.info("  per-theme:")
        for theme, s in sorted(result["themes"].items(), key=lambda kv: -kv[1]["f1"]):
            log.info("     %-34s P=%.2f R=%.2f F1=%.2f (tp=%d fp=%d fn=%d)",
                     theme, s["precision"], s["recall"], s["f1"], s["tp"], s["fp"], s["fn"])

    log.info(
        "  GATE (>=85%% on is_substantive and surface): %s",
        "PASS — safe to backfill" if result["passes_gate"] else "FAIL — keep tuning",
    )

    if save:
        with connect() as conn, conn.cursor() as cur:
            cur.execute(
                """INSERT INTO eval_runs (prompt_version, taxonomy_version, model,
                                          n_units, scores)
                   VALUES (%s,%s,%s,%s,%s)""",
                (PROMPT_VERSION, tax.version, rows[0]["model"],
                 result["n_units"], json.dumps(result)),
            )
        log.info("  saved to eval_runs for comparison against future prompt changes")


if __name__ == "__main__":
    main()
