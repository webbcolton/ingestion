from pipeline.privacy.redact import assert_no_pii, redact

SAMPLE = (
    "Hi, this is Marcus Delgado calling about the 2019 Silverado, "
    "VIN 1GCVKREC5FZ904831. You can reach me at (415) 555-0182 or "
    "marcus.delgado@example.com. I live at 4821 Fillmore Street, 94115. "
    "I put down a $2,000 deposit three weeks ago and the title still hasn't moved."
)


def test_masks_core_pii_types():
    out = redact(SAMPLE).text
    assert "1GCVKREC5FZ904831" not in out
    assert "marcus.delgado@example.com" not in out
    assert "415" not in out
    assert "[VIN]" in out and "[EMAIL]" in out and "[PHONE]" in out


def test_keeps_the_substance_of_the_complaint():
    # Money and elapsed time are the complaint. Redaction must not eat them.
    out = redact(SAMPLE).text
    assert "$2,000" in out
    assert "three weeks" in out
    assert "title" in out
    assert "Silverado" in out


def test_known_names_masked_from_hubspot():
    out = redact(SAMPLE, known_names=["Marcus Delgado"]).text
    assert "Marcus Delgado" not in out
    assert "[NAME]" in out


def test_entity_spans_from_scribe():
    text = "Ask Priya about it."
    out = redact(text, entities=[{"type": "person", "text": "Priya"}]).text
    assert "Priya" not in out and "[NAME]" in out


def test_overlapping_spans_do_not_corrupt_text():
    # VIN and PLATE patterns both match here; output must stay well-formed.
    out = redact("VIN 1GCVKREC5FZ904831 plate 7ABC123").text
    assert out.count("[") == out.count("]")
    assert "1GCVKREC5FZ904831" not in out


def test_assert_no_pii_blocks_a_leak():
    import pytest

    assert_no_pii(redact(SAMPLE).text)  # clean text passes
    with pytest.raises(ValueError, match="unredacted"):
        assert_no_pii("call me at 415-555-0182", context="verbatim")


def test_empty_and_none_are_safe():
    assert redact(None).text == ""
    assert redact("").text == ""
    assert_no_pii(None)


def test_phone_pattern_does_not_match_inside_longer_digit_runs():
    # Regression: a 12-digit timestamp in an internal id was matching the 10-digit
    # phone window and tripping the publish gate on our own identifiers.
    assert_no_pii("sms-9b3f9e61f58d-20260806-2031")
    assert_no_pii("order reference 202608062031")
    assert "[PHONE]" not in redact("reference 202608062031").text


def test_all_common_phone_formats_still_caught():
    for raw in [
        "(415) 555-0182", "415-555-0182", "415.555.0182",
        "4155550182", "+1 415 555 0182", "+14155550182",
    ]:
        assert "[PHONE]" in redact(raw).text, raw
