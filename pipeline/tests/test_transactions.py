"""Transaction identity and resolution precedence.

These encode two corrections that were expensive to find: the transaction is the
Caramel record (not the deal), and a stated CRM association always beats a
phone-number inference.
"""
from datetime import UTC, datetime, timedelta

from pipeline.db import fetch_all, fetch_one
from pipeline.ingest.hubspot_transactions import canonical_status, is_pre_transaction
from pipeline.ingest.threading import _pick_explicit_transaction
from pipeline.resolve.transactions import association_confidence


def test_pre_transaction_uses_the_real_status_enum():
    # transaction_type (full/lite/c2c oppt) is the product tier and must never
    # drive this. Only transaction_status does.
    assert is_pre_transaction("Pre-Transaction") is True
    assert is_pre_transaction("Active") is False
    assert is_pre_transaction("Inactive") is False
    assert is_pre_transaction("Completed") is False
    # Unknown stays distinct from "no" — a null is not a negative.
    assert is_pre_transaction(None) is None
    assert is_pre_transaction("") is None


def test_status_falls_back_to_live_caramel_field():
    assert canonical_status(None, "pre-transaction") == "Pre-Transaction"
    assert canonical_status("", "completed") == "Completed"
    assert canonical_status("Active", "inactive") == "Active"
    assert canonical_status(None, None) is None


def test_contact_inference_never_masquerades_as_crm_truth():
    assert association_confidence("crm_association") == ("crm_association", 1.0)
    assert association_confidence("contact_window") == ("contact_window", 0.85)
    assert association_confidence("contact_nearest") == ("contact_nearest", 0.4)


def test_multi_transaction_association_requires_one_window_winner():
    occurred_at = datetime(2026, 8, 1, tzinfo=UTC)
    transactions = {
        "near": {
            "txn_id": "near",
            "created_at": occurred_at - timedelta(days=3),
            "completed_at": occurred_at + timedelta(days=3),
        },
        "far": {
            "txn_id": "far",
            "created_at": occurred_at - timedelta(days=100),
            "completed_at": occurred_at - timedelta(days=90),
        },
    }

    assert _pick_explicit_transaction(
        ["far", "near"], occurred_at, transactions
    ) == ("near", "crm_association_window")
    assert _pick_explicit_transaction(
        ["near", "near"], occurred_at, transactions
    ) == ("near", "crm_association")

    transactions["also_near"] = {
        "txn_id": "also_near",
        "created_at": occurred_at - timedelta(days=1),
        "completed_at": None,
    }
    assert _pick_explicit_transaction(
        ["near", "also_near"], occurred_at, transactions
    ) is None


def test_transactions_are_keyed_on_the_caramel_record():
    rows = fetch_all(
        "SELECT id, source, hs_transaction_id FROM transactions "
        "WHERE source = 'hubspot_transaction'"
    )
    assert rows, "seed the demo first: python -m pipeline.demo --reset"
    for r in rows:
        assert r["hs_transaction_id"]
        assert r["id"] == f"txn:{r['hs_transaction_id']}"


def test_completion_and_duration_come_from_buyer_paid_date():
    row = fetch_one(
        """SELECT t.status, t.completed_at, t.duration_hours, h.buyer_first_paid_date
           FROM transactions t JOIN hubspot_transactions h ON h.id = t.hs_transaction_id
           WHERE t.status = 'Completed' AND t.completed_at IS NOT NULL LIMIT 1"""
    )
    assert row, "expected at least one completed transaction in the demo data"
    assert row["completed_at"] == row["buyer_first_paid_date"]
    assert row["duration_hours"] and float(row["duration_hours"]) > 0


def test_incomplete_transactions_have_no_duration():
    # "Still open" must read as null, not as zero — a zero would silently drag
    # down any average time-to-paid.
    rows = fetch_all(
        "SELECT duration_hours FROM transactions "
        "WHERE completed_at IS NULL AND source = 'hubspot_transaction'"
    )
    assert rows
    assert all(r["duration_hours"] is None for r in rows)


def test_crm_association_outranks_phone_inference():
    rows = fetch_all(
        "SELECT match_method, confidence FROM transaction_communications"
    )
    assert rows, "run pipeline.resolve.transactions first"
    by_method = {r["match_method"]: float(r["confidence"]) for r in rows}
    assert "crm_association" in by_method, "the association path never fired"
    assert by_method["crm_association"] == 1.0
    for inferred in ("txn_contact_phone", "time_window"):
        if inferred in by_method:
            assert by_method["crm_association"] > by_method[inferred]


def test_hubspot_sourced_threads_survive_having_no_phone_number():
    # These resolve by association, so filtering them out on a null phone would
    # silently drop every HubSpot-logged SMS.
    threads = fetch_all(
        "SELECT id FROM sms_threads WHERE e164 IS NULL AND hs_transaction_id IS NOT NULL"
    )
    assert threads
    linked = fetch_all(
        """SELECT comm_id FROM transaction_communications
           WHERE comm_type = 'sms_thread' AND match_method = 'crm_association'"""
    )
    assert {t["id"] for t in threads} <= {r["comm_id"] for r in linked}
