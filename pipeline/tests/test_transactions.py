"""Transaction identity and resolution precedence.

These encode two corrections that were expensive to find: the transaction is the
Caramel record (not the deal), and a stated CRM association always beats a
phone-number inference.
"""
from pipeline.db import fetch_all, fetch_one
from pipeline.ingest.hubspot_transactions import is_pre_transaction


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
    for inferred in ("deal_contact_phone", "time_window"):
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
