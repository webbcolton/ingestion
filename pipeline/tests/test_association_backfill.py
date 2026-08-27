import csv
import json
from datetime import UTC, datetime, timedelta

import click
import pytest

from hubspot_workflows.backfill_sms_associations import (
    _approved_rows,
    classify_match,
)


def _transaction(txn_id: str, start, end=None):
    return {"txn_id": txn_id, "created_at": start, "completed_at": end}


def test_single_matching_window_is_proposed():
    sms_at = datetime(2026, 8, 1, tzinfo=UTC)
    result = classify_match(
        [_transaction("txn-1", sms_at - timedelta(days=2))],
        sms_at,
    )

    assert result["status"] == "proposed"
    assert result["recommended_transaction_id"] == "txn-1"
    assert result["confidence"] == 0.95


def test_overlapping_windows_require_review():
    sms_at = datetime(2026, 8, 1, tzinfo=UTC)
    result = classify_match(
        [
            _transaction("txn-1", sms_at - timedelta(days=2)),
            _transaction("txn-2", sms_at - timedelta(days=1)),
        ],
        sms_at,
    )

    assert result["status"] == "ambiguous"
    assert result["recommended_transaction_id"] is None


def test_nearest_transaction_outside_window_is_not_guessed():
    sms_at = datetime(2026, 8, 1, tzinfo=UTC)
    result = classify_match(
        [
            _transaction(
                "txn-1",
                sms_at - timedelta(days=100),
                sms_at - timedelta(days=90),
            )
        ],
        sms_at,
    )

    assert result["status"] == "unresolved"
    assert result["reason"] == "no_transaction_window_matches"


def test_apply_reads_only_explicit_valid_approvals(tmp_path):
    path = tmp_path / "review.jsonl"
    rows = [
        {
            "sms_id": "sms-1",
            "candidate_transactions": [{"transaction_id": "txn-1"}],
            "recommended_transaction_id": "txn-1",
            "approved_transaction_id": None,
            "review_decision": "approve",
        },
        {
            "sms_id": "sms-2",
            "candidate_transactions": [{"transaction_id": "txn-2"}],
            "recommended_transaction_id": "txn-2",
            "approved_transaction_id": None,
            "review_decision": None,
        },
    ]
    path.write_text("\n".join(json.dumps(row) for row in rows))

    assert _approved_rows(path) == [("sms-1", "txn-1")]


def test_apply_rejects_transaction_outside_candidate_set(tmp_path):
    path = tmp_path / "review.jsonl"
    path.write_text(json.dumps({
        "sms_id": "sms-1",
        "candidate_transactions": [{"transaction_id": "txn-1"}],
        "recommended_transaction_id": None,
        "approved_transaction_id": "txn-other",
        "review_decision": "approve",
    }))

    with pytest.raises(click.ClickException):
        _approved_rows(path)


def test_apply_accepts_spreadsheet_review(tmp_path):
    path = tmp_path / "review.csv"
    with path.open("w", newline="") as fh:
        writer = csv.DictWriter(
            fh,
            fieldnames=[
                "sms_id", "candidate_transactions",
                "recommended_transaction_id", "approved_transaction_id",
                "review_decision",
            ],
        )
        writer.writeheader()
        writer.writerow({
            "sms_id": "sms-1",
            "candidate_transactions": json.dumps([{"transaction_id": "txn-1"}]),
            "recommended_transaction_id": "txn-1",
            "approved_transaction_id": "",
            "review_decision": "approve",
        })

    assert _approved_rows(path) == [("sms-1", "txn-1")]
