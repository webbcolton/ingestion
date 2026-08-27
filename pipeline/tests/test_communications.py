"""Parser tests built from the real HubSpot 'Logged SMS' body format.

The two SAMPLE bodies below reproduce what the HubSpot UI renders for an
Aircall-logged SMS, including the nested-quote case where an agent relays a third
party's words.
"""
from pipeline.ingest.hubspot_communications import html_to_text, parse_communication

RECEIVED = (
    "<div><strong>SMS Received</strong> from <strong>Charles Atherton</strong> on "
    "<strong>Gavan Bruderer</strong></div><br>"
    "<div><strong>Message:</strong> Gavin, I&#39;m ready to make the payment. Can you "
    "get Randy and the seller on a conference call to figure out where the difficulties "
    "remain?</div><br>"
    "<div><strong>Status:</strong> Received</div>"
)

RELAYED = (
    "<div><strong>SMS Received</strong> from <strong>Charles Atherton</strong> on "
    "<strong>Gavan Bruderer</strong></div><br>"
    "<div><strong>Message:</strong> From Randy:&quot;Just recieved the 5th and 6th call. "
    "2 more links. Both failed void&quot;.</div><br>"
    "<div><strong>Status:</strong> Received</div>"
)

SENT = (
    "<div><strong>SMS Sent</strong> from <strong>Gavan Bruderer</strong> to "
    "<strong>Charles Atherton</strong></div><br>"
    "<div><strong>Message:</strong> Setting that call up now.</div><br>"
    "<div><strong>Status:</strong> Sent</div>"
)

MMS_WITHOUT_MESSAGE_LABEL = (
    "<div><strong>MMS Received</strong> from <strong>Charles Atherton</strong> on "
    "<strong>Gavan Bruderer</strong></div><br>"
    "<div>Photo of the signed paperwork attached.</div><br>"
    "<div><strong>Status:</strong> Received</div>"
)


def test_extracts_inbound_message_and_parties():
    out = parse_communication(RECEIVED)
    assert out["direction"] == "inbound"
    assert out["counterparty"] == "Charles Atherton"
    assert out["agent"] == "Gavan Bruderer"
    assert out["status"] == "Received"
    assert out["message"].startswith("Gavin, I'm ready to make the payment")
    assert "conference call" in out["message"]


def test_outbound_flips_counterparty_and_agent():
    out = parse_communication(SENT)
    assert out["direction"] == "outbound"
    assert out["counterparty"] == "Charles Atherton"
    assert out["agent"] == "Gavan Bruderer"
    assert out["message"] == "Setting that call up now."


def test_mms_without_message_label_is_parsed_cleanly():
    out = parse_communication(MMS_WITHOUT_MESSAGE_LABEL)
    assert out["direction"] == "inbound"
    assert out["counterparty"] == "Charles Atherton"
    assert out["agent"] == "Gavan Bruderer"
    assert out["message"] == "Photo of the signed paperwork attached."
    assert out["status"] == "Received"


def test_html_entities_decoded():
    # &#39; and &quot; must survive as real punctuation, or verbatim validation
    # will reject quotes that are genuinely present in the source.
    assert "I'm" in parse_communication(RECEIVED)["message"]
    assert '"' in parse_communication(RELAYED)["message"]


def test_relayed_third_party_message_preserved_whole():
    out = parse_communication(RELAYED)
    assert out["message"].startswith("From Randy:")
    assert "Both failed void" in out["message"]


def test_status_label_not_swallowed_into_message():
    out = parse_communication(RECEIVED)
    assert "Status:" not in out["message"]
    assert not out["message"].rstrip().endswith("Received")


def test_unknown_format_degrades_to_full_text():
    # An integration format change must lose structure, never the text itself.
    out = parse_communication("<div>totally different layout, no header</div>")
    assert "totally different layout" in out["message"]
    assert out["direction"] is None


def test_empty_input_is_safe():
    out = parse_communication(None)
    assert out["message"] == "" and out["direction"] is None
    assert html_to_text(None) == ""


def test_parsed_message_survives_redaction_readably():
    from pipeline.privacy.redact import redact

    out = parse_communication(RECEIVED)
    red = redact(out["message"], known_names=["Gavin", "Randy"]).text
    # Names masked, but the substance of the request must remain legible.
    assert "Randy" not in red
    assert "conference call" in red and "payment" in red
