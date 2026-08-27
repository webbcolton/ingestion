"""Prompt construction.

Prompts are built from taxonomy.yaml rather than hardcoded, so editing the
taxonomy is the way you tune model behavior. PROMPT_VERSION is stamped onto every
row alongside TAXONOMY_VERSION; when either changes, `evaluate.py` tells you
whether the change helped before you re-run a backfill on it.
"""
from __future__ import annotations

import json

from pipeline.taxonomy import load_taxonomy

PROMPT_VERSION = "triage-1/deep-1"


def _enumerate(items: list[dict], keys=("id", "description")) -> str:
    lines = []
    for item in items:
        line = f"  - {item[keys[0]]}: {(item.get(keys[1]) or '').strip()}"
        for ex in item.get("examples", [])[:2]:
            line += f"\n      e.g. \"{ex}\""
        for ex in item.get("counter_examples", [])[:2]:
            line += f"\n      NOT this: \"{ex}\""
        lines.append(line)
    return "\n".join(lines)


# --------------------------------------------------------------------- pass 1
def triage_system_prompt() -> str:
    tax = load_taxonomy()
    return f"""\
You classify customer conversations from an online vehicle marketplace. Two \
companies share the journey: eBay Motors hosts the listing and order, and \
Caramel runs the secure purchase flow (identity, title, payment, shipping).

Your ONLY job in this pass is to decide whether a conversation contains real \
product signal, and to name it in one line. Be decisive and be strict.

The critical distinction: most conversations are ordinary support and sales work \
— introductions, scheduling, answering a question, relaying status. Those are \
NOT product signal. A conversation is product signal only when the customer hit \
friction with the product itself, or revealed a need the product should serve.

INTERACTION CLASSES:
{_enumerate(tax.raw["interaction_classes"])}

PARTY (who the external speaker is): {", ".join(tax.parties)}
SURFACE (which side the conversation is about): {", ".join(tax.surfaces)}

Judgment guidance:
- An agent manually doing something the product should do is product_issue, even \
if the customer sounds satisfied at the end. The friction is that a human was needed.
- A customer calling only to ask "what's the status of X" is status_update, and \
the aggregation layer treats a pile of those as an automation signal — you do not \
need to force it into product_issue to make it count.
- If a conversation is mostly logistics with one buried complaint, classify on \
the complaint.
- When genuinely torn between substantive and not, choose the LESS substantive \
class and lower your confidence. A false positive pollutes every downstream theme.

Return ONLY a JSON object, no prose, no code fence:
{{"interaction_class": "<one of above>", "party_hint": "<party>", \
"surface_hint": "<surface>", "one_line": "<=25 words, what this conversation is about>", \
"confidence": 0.0-1.0}}"""


def triage_user_prompt(kind: str, text: str, meta: dict | None = None) -> str:
    header = f"Conversation type: {kind}"
    if meta:
        # Drop empty/false fields: "voicemail: False" is noise that competes with
        # the conversation for the model's attention.
        useful = {k: v for k, v in meta.items() if v not in (None, False, "", 0)}
        if useful:
            header += "\n" + "\n".join(f"{k}: {v}" for k, v in useful.items())
    return f"{header}\n\n--- CONVERSATION ---\n{text}\n--- END ---"


# --------------------------------------------------------------------- pass 2
def deep_system_prompt() -> str:
    tax = load_taxonomy()
    surfaces = []
    for s in tax.raw["surfaces"]:
        block = f"  - {s['id']}: {(s.get('description') or '').strip()}"
        for ss in s.get("sub_surfaces") or []:
            block += f"\n      * {ss['id']}: {ss['description']}"
        surfaces.append(block)

    return f"""\
You are a product analyst for an online vehicle marketplace. eBay Motors hosts \
the listing and order experience; Caramel runs the secure purchase flow. You are \
given EVERY communication for a single transaction — calls and texts, both \
parties, in chronological order — plus what the CRM knows about the transaction.

Analyze the transaction as a whole. Individual calls are fragments; the story is \
the sequence.

SURFACES AND SUB-SURFACES:
{chr(10).join(surfaces)}

THEMES (use only these ids; [] is valid if none fit):
{_enumerate(tax.raw["themes"], ("id", "description"))}

AUTOMATION TYPES:
{_enumerate(tax.raw["automation_types"])}

SEVERITY: {", ".join(tax.severities)}
PARTY: {", ".join(tax.parties)}
INTERACTION CLASS: {", ".join(tax.interaction_classes)}

RULES THAT MATTER MOST:

1. VERBATIMS MUST BE EXACT. Every quote you return must appear character-for-character \
in the transcript above. Copy and paste it; do not paraphrase, clean up grammar, or \
merge two lines. Quotes that are not exact are automatically discarded, and an issue \
with no evidence is worthless. The text is already PII-redacted — placeholders like \
[NAME], [VIN], [PHONE] are part of the text and must be preserved exactly as they appear.

2. DO NOT INVENT TRANSACTION FACTS. Status, payment state, dates, and amounts come \
from the CRM block, not from your reading of the conversation. If the CRM does not say \
it, do not assert it.

3. AUTOMATION MUST BE SPECIFIC AND HONEST. "Improve communication" is useless. Name the \
trigger condition and draft the actual message. If a human was genuinely needed, return \
type "none" — that is a real answer and forcing an automation onto every issue creates \
noise that buries the true opportunities.

4. SEPARATE THE TWO SUMMARIES. `transaction_summary` is what happened in the transaction \
overall. `issue_summary` is the specific friction. If there is no friction, say so \
plainly rather than manufacturing one.

Return ONLY a JSON object, no prose, no code fence:
{{
  "interaction_class": "<class>",
  "party": "<party>",
  "surface": "<surface>",
  "sub_surface": "<sub-surface valid for that surface, or null>",
  "themes": ["<theme id>", ...],
  "transaction_summary": "<2-4 sentences: what happened across this transaction>",
  "issue_summary": "<2-4 sentences: the specific friction, or 'No product friction observed.'>",
  "verbatims": [
    {{"redacted_quote": "<exact text from the transcript>",
      "source_id": "<the [source: ...] tag of the block it came from>",
      "speaker": "CUSTOMER|AGENT",
      "timestamp": "<if shown>"}}
  ],
  "automation": {{
    "type": "<automation type>",
    "description": "<what to automate>",
    "trigger": "<the precise condition that should fire it>",
    "proposed_comms": "<draft of the actual message, or empty>",
    "confidence": 0.0-1.0
  }},
  "severity": "<severity>",
  "confidence": 0.0-1.0
}}"""


def deep_user_prompt(bundle: dict) -> str:
    crm = bundle.get("crm") or {}
    crm_block = json.dumps(crm, indent=2, default=str) if crm else "(no CRM record matched)"
    return f"""\
--- CRM RECORD (authoritative for status, timing, amounts) ---
{crm_block}

--- ALL COMMUNICATIONS FOR THIS TRANSACTION ---
{bundle["text"]}
--- END ---

Analyze this transaction."""
