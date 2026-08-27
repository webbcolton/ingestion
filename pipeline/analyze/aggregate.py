"""Aggregate insights into recurring issues and ranked automation opportunities.

Deliberately deterministic SQL rather than another model pass: once each
transaction is labeled, "which issues recur" is counting, and counting should be
reproducible and auditable. The model's judgment belongs in the label, not in the
arithmetic on top of it.
"""
from __future__ import annotations

import json
from datetime import date, timedelta

import click

from pipeline.db import connect, fetch_all
from pipeline.util import log, setup_logging

# Severity -> weight, used to rank opportunities. A blocking issue affecting ten
# transactions outranks a low-severity one affecting thirty.
SEVERITY_WEIGHT = {"blocking": 4.0, "high": 3.0, "medium": 2.0, "low": 1.0}

RECURRING = """
INSERT INTO recurring_issues (theme, period_start, period_end, surface, party,
                              occurrences, affected_transactions, confirmed_transactions,
                              amount_known_transactions, affected_vehicle_value,
                              prev_occurrences, trend, avg_severity,
                              example_transaction_ids, computed_at)
WITH latest_insight AS (
    SELECT DISTINCT ON (i.transaction_id)
           i.transaction_id, i.themes, i.surface, i.party, i.severity,
           i.is_substantive, i.created_at
    FROM insights i
    WHERE i.occurred_at >= %(start)s AND i.occurred_at < %(end)s
    ORDER BY i.transaction_id, i.created_at DESC
),
transaction_quality AS (
    SELECT transaction_id,
           bool_or(match_method IN ('crm_association', 'hubspot_call_link')) AS has_direct_link
    FROM transaction_communications
    GROUP BY transaction_id
),
issue_rows AS (
    SELECT DISTINCT
           i.transaction_id, theme, i.surface, i.party, i.severity, t.amount,
           COALESCE(q.has_direct_link, false) AS has_direct_link
    FROM latest_insight i
    CROSS JOIN LATERAL unnest(COALESCE(i.themes, ARRAY[]::text[])) AS themes(theme)
    JOIN transactions t ON t.id = i.transaction_id
    LEFT JOIN transaction_quality q ON q.transaction_id = i.transaction_id
    WHERE i.is_substantive
      AND t.source = 'hubspot_transaction'
)
SELECT
    theme,
    %(start)s::date, %(end)s::date,
    surface, party,
    count(*) AS occurrences,
    count(*) AS affected_transactions,
    count(*) FILTER (WHERE has_direct_link) AS confirmed_transactions,
    count(amount) AS amount_known_transactions,
    sum(amount) AS affected_vehicle_value,
    NULL::integer, NULL::numeric,
    avg(CASE severity
        WHEN 'blocking' THEN 4 WHEN 'high' THEN 3
        WHEN 'medium' THEN 2 ELSE 1 END)::numeric,
    (array_agg(transaction_id ORDER BY
        CASE severity WHEN 'blocking' THEN 4 WHEN 'high' THEN 3
                      WHEN 'medium' THEN 2 ELSE 1 END DESC))[1:5],
    now()
FROM issue_rows
GROUP BY theme, surface, party
ON CONFLICT (theme, period_start, period_end, surface, party) DO UPDATE SET
    occurrences = EXCLUDED.occurrences,
    affected_transactions = EXCLUDED.affected_transactions,
    confirmed_transactions = EXCLUDED.confirmed_transactions,
    amount_known_transactions = EXCLUDED.amount_known_transactions,
    affected_vehicle_value = EXCLUDED.affected_vehicle_value,
    avg_severity = EXCLUDED.avg_severity,
    example_transaction_ids = EXCLUDED.example_transaction_ids,
    computed_at = now()
"""

TREND = """
UPDATE recurring_issues r SET
    prev_occurrences = p.occurrences,
    trend = CASE WHEN p.occurrences > 0
                 THEN round((r.occurrences - p.occurrences)::numeric / p.occurrences, 3)
            END
FROM recurring_issues p
WHERE r.theme = p.theme
  AND r.surface IS NOT DISTINCT FROM p.surface
  AND r.party IS NOT DISTINCT FROM p.party
  AND r.period_start = %(start)s
  AND p.period_start = %(prev_start)s
  AND p.period_end = %(start)s
"""

# `status_update` volume is itself an automation signal: every one of those calls
# is a customer phoning to ask something the product could have told them.
OPPORTUNITIES = """
WITH latest_insight AS (
    SELECT DISTINCT ON (i.transaction_id) i.*
    FROM insights i
    WHERE i.occurred_at >= %(start)s AND i.occurred_at < %(end)s
    ORDER BY i.transaction_id, i.created_at DESC
)
SELECT
    i.automation->>'type'           AS automation_type,
    i.surface, i.party,
    count(*)                        AS occurrences,
    avg(CASE i.severity WHEN 'blocking' THEN 4 WHEN 'high' THEN 3
                        WHEN 'medium' THEN 2 ELSE 1 END)::numeric AS avg_severity,
    avg((i.automation->>'confidence')::numeric)                   AS avg_confidence,
    mode() WITHIN GROUP (ORDER BY i.automation->>'description')    AS description,
    mode() WITHIN GROUP (ORDER BY i.automation->>'trigger')        AS trigger_condition,
    mode() WITHIN GROUP (ORDER BY i.automation->>'proposed_comms') AS proposed_comms,
    (array_agg(i.transaction_id))[1:5]                             AS examples,
    jsonb_agg(i.verbatims->0) FILTER (WHERE jsonb_array_length(i.verbatims) > 0)
                                                                   AS verbatims
FROM latest_insight i
WHERE i.is_substantive
  AND i.automation->>'type' IS NOT NULL
  AND i.automation->>'type' <> 'none'
GROUP BY 1, 2, 3
ORDER BY occurrences DESC
"""


def compute(period_days: int = 30) -> dict:
    end = date.today() + timedelta(days=1)
    start = end - timedelta(days=period_days)
    prev_start = start - timedelta(days=period_days)
    params = {"start": start, "end": end, "prev_start": prev_start}

    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(RECURRING, params)
            cur.execute(RECURRING, {"start": prev_start, "end": start})
            cur.execute(TREND, params)

            cur.execute("DELETE FROM automation_opportunities WHERE computed_at < now()")
            cur.execute(OPPORTUNITIES, params)
            rows = cur.fetchall()

            for r in rows:
                impact = (
                    r["occurrences"]
                    * float(r["avg_severity"] or 1)
                    * float(r["avg_confidence"] or 0.5)
                )
                title = _title(r["automation_type"], r["surface"], r["description"])
                cur.execute(
                    """INSERT INTO automation_opportunities (
                           automation_type, title, problem_statement, proposed_comms,
                           trigger_condition, surface, party, occurrences, avg_severity,
                           impact_score, example_transaction_ids, example_verbatims)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (
                        r["automation_type"], title, r["description"], r["proposed_comms"],
                        r["trigger_condition"], r["surface"], r["party"], r["occurrences"],
                        r["avg_severity"], round(impact, 2), r["examples"],
                        json.dumps(r["verbatims"] or []),
                    ),
                )
    return {"period": f"{start}..{end}", "opportunities": len(rows)}


def _title(automation_type: str, surface: str | None, description: str | None) -> str:
    label = (automation_type or "opportunity").replace("_", " ").title()
    where = (surface or "").replace("_", " ") or "general"
    if description:
        return f"{label} — {description[:70]}"
    return f"{label} in {where}"


@click.command()
@click.option("--period-days", default=30)
def main(period_days: int) -> None:
    setup_logging()
    result = compute(period_days)
    log.info("aggregated %s", result)

    top = fetch_all(
        """SELECT theme, surface, party, affected_transactions,
                  confirmed_transactions, amount_known_transactions,
                  affected_vehicle_value,
                  round(avg_severity,2) AS sev, trend
           FROM recurring_issues
           WHERE period_end >= current_date
           ORDER BY affected_transactions DESC, avg_severity DESC LIMIT 10"""
    )
    if top:
        log.info("top recurring issues:")
        for t in top:
            arrow = ""
            if t["trend"] is not None:
                arrow = f"  {'+' if t['trend'] >= 0 else ''}{float(t['trend']) * 100:.0f}%"
            log.info(
                "  %-34s %-13s %-7s txns=%-3d confirmed=%-3d "
                "value=$%-10.0f coverage=%d/%d sev=%s%s",
                t["theme"], t["surface"], t["party"], t["affected_transactions"],
                t["confirmed_transactions"],
                float(t["affected_vehicle_value"] or 0),
                t["amount_known_transactions"], t["affected_transactions"],
                t["sev"], arrow,
            )

    opps = fetch_all(
        """SELECT automation_type, title, occurrences, impact_score
           FROM automation_opportunities ORDER BY impact_score DESC LIMIT 5"""
    )
    if opps:
        log.info("top automation opportunities:")
        for o in opps:
            log.info("  [%.1f] %-22s n=%d  %s",
                     o["impact_score"], o["automation_type"], o["occurrences"], o["title"][:70])


if __name__ == "__main__":
    main()
