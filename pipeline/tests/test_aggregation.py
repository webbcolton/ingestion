from pipeline.analyze.aggregate import compute
from pipeline.db import fetch_all


def test_issue_rollups_count_transactions_and_sum_known_vehicle_value():
    compute(period_days=60)
    rows = fetch_all(
        """SELECT occurrences, affected_transactions,
                  confirmed_transactions, amount_known_transactions,
                  affected_vehicle_value
           FROM recurring_issues
           WHERE period_end >= current_date"""
    )

    assert rows
    assert all(r["occurrences"] == r["affected_transactions"] for r in rows)
    assert all(
        r["confirmed_transactions"] <= r["affected_transactions"]
        for r in rows
    )
    assert all(
        r["amount_known_transactions"] <= r["affected_transactions"]
        for r in rows
    )
    assert any(
        r["amount_known_transactions"] > 0 and r["affected_vehicle_value"] > 0
        for r in rows
    )
