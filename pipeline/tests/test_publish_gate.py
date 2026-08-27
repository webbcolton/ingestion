"""The publish gate is the control the entire privacy design rests on.
If it can be bypassed, 'PII stays local' is not true."""
import pytest

from pipeline.privacy.redact import assert_no_pii
from pipeline.publish.to_supabase import (
    _amount_bucket,
    _ref,
    _rounded_aggregate_value,
    build_theme_rows,
)


def test_poisoned_verbatim_is_blocked():
    with pytest.raises(ValueError, match="unredacted PHONE"):
        assert_no_pii("he said call 415-555-0182 anytime", "insights.verbatim")


def test_poisoned_email_blocked():
    with pytest.raises(ValueError, match="unredacted EMAIL"):
        assert_no_pii("forward to marcus.delgado@example.com", "insights.issue_summary")


def test_poisoned_vin_blocked():
    with pytest.raises(ValueError, match="unredacted VIN"):
        assert_no_pii("the vehicle 1GCVKREC5FZ904831 never shipped")


def test_redacted_text_passes():
    assert_no_pii("[NAME] said the [VIN] did not match, $2,000 deposit, three weeks")


def test_transaction_ref_is_opaque_and_stable():
    a, b = _ref("txn:9001"), _ref("txn:9001")
    assert a == b
    assert "9001" not in a
    assert a != _ref("txn:9002")


def test_amounts_are_bucketed_not_exact():
    assert _amount_bucket(28500) == "25-50k"
    assert _amount_bucket(None) is None
    assert "28500" not in str(_amount_bucket(28500))


def test_aggregate_vehicle_value_is_rounded_and_suppressed_when_sparse():
    assert _rounded_aggregate_value(128500, 4) == 130000
    assert _rounded_aggregate_value(28500, 1) is None


def test_theme_rows_match_dashboard_contract():
    themes = build_theme_rows()

    assert themes
    assert {row["id"] for row in themes} >= {
        "identity_verification_failure",
        "payment_status_opacity",
    }
    assert all(
        set(row) == {"id", "label", "description", "surface", "sub_surface"}
        for row in themes
    )
    assert all(row["label"] and row["description"] for row in themes)
