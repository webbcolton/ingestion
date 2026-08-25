from pipeline.label.validate import normalize, validate_verbatims

SOURCE = """[12s] CUSTOMER: I uploaded my license three times and it keeps rejecting it.
[31s] AGENT: Let me take a look at that for you.
[48s] CUSTOMER: The deposit came out of my account but the order still says unpaid."""


def test_exact_quote_kept():
    result = validate_verbatims(
        [{"redacted_quote": "I uploaded my license three times and it keeps rejecting it."}],
        SOURCE,
    )
    assert len(result.kept) == 1 and not result.rejected


def test_fabricated_quote_rejected():
    result = validate_verbatims(
        [{"redacted_quote": "I am extremely frustrated with this entire process."}], SOURCE
    )
    assert not result.kept
    assert result.rejected[0]["reason"] == "not found verbatim in source"


def test_paraphrase_is_treated_as_fabrication():
    # Close in meaning, not in words. Must still be rejected.
    result = validate_verbatims(
        [{"redacted_quote": "I uploaded my license several times and it kept getting rejected"}],
        SOURCE,
    )
    assert not result.kept


def test_speaker_label_prefix_tolerated():
    result = validate_verbatims(
        [{"redacted_quote": "CUSTOMER: Let me take a look at that for you."}], SOURCE
    )
    assert len(result.kept) == 1


def test_whitespace_and_smart_quotes_normalized():
    result = validate_verbatims(
        [{"redacted_quote": "I  uploaded my  license three times\nand it keeps rejecting it."}],
        SOURCE,
    )
    assert len(result.kept) == 1


def test_redaction_placeholders_survive_matching():
    src = "[5s] CUSTOMER: the [VIN] you sent does not match my paperwork"
    result = validate_verbatims(
        [{"redacted_quote": "the [VIN] you sent does not match my paperwork"}], src
    )
    assert len(result.kept) == 1


def test_too_short_rejected():
    result = validate_verbatims([{"redacted_quote": "yes"}], SOURCE)
    assert not result.kept and "too short" in result.rejected[0]["reason"]


def test_rejection_rate():
    result = validate_verbatims(
        [
            {"redacted_quote": "Let me take a look at that for you."},
            {"redacted_quote": "This never happened in the call at all."},
        ],
        SOURCE,
    )
    assert result.rejection_rate == 0.5


def test_normalize_is_idempotent():
    assert normalize(normalize("  A  B ")) == normalize("  A  B ")
