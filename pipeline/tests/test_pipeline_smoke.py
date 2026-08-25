"""End-to-end smoke test over the seeded demo data."""
from pipeline.label.bundle import build_bundle, transactions_with_substantive_signal
from pipeline.util import to_e164


def test_phone_normalization_is_consistent_across_sources():
    # Aircall gives raw digits, HubSpot gives formatted. Both must normalize the
    # same way or transaction resolution silently matches nothing.
    assert to_e164("4155550182") == "+14155550182"
    assert to_e164("(415) 555-0182") == "+14155550182"
    assert to_e164("+1 415-555-0182") == "+14155550182"
    assert to_e164("garbage") is None
    assert to_e164(None) is None


def test_bundle_consolidates_multiple_communications():
    ids = transactions_with_substantive_signal()
    assert ids, "seed the demo data first: python -m pipeline.demo --reset"
    bundle = build_bundle(ids[0])
    assert bundle["comm_count"] >= 1
    assert "[source:" in bundle["text"]
    assert bundle["last_comm_at"] is not None


def test_bundle_carries_crm_context_not_model_guesses():
    ids = transactions_with_substantive_signal()
    bundle = build_bundle(ids[0])
    # status / pre-transaction / duration must come from the CRM block
    assert "crm" in bundle
    assert bundle["crm"].get("id")


def test_bundle_contains_no_raw_pii():
    from pipeline.privacy.redact import assert_no_pii

    for tid in transactions_with_substantive_signal():
        bundle = build_bundle(tid)
        # Bundles are what get sent to the model provider.
        assert_no_pii(bundle["text"], f"bundle for {tid}")
