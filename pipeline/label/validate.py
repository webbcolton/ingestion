"""Verbatim validation.

Models fabricate quotes — confidently, and in a register that reads exactly like
the source. An issue backed by a quote nobody said is worse than an issue with no
quote at all, because it survives review. So every returned quote is checked
against the actual transcript, and anything that is not really there is dropped.

Matching is normalized (whitespace, smart quotes, case) because models reflow
text harmlessly. It is NOT fuzzy on content: a paraphrase is a fabrication.
"""
from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass

_WS = re.compile(r"\s+")
_QUOTES = str.maketrans({"‘": "'", "’": "'", "“": '"', "”": '"',
                         "–": "-", "—": "-"})


def normalize(text: str) -> str:
    text = unicodedata.normalize("NFKC", text or "").translate(_QUOTES)
    return _WS.sub(" ", text).strip().lower()


@dataclass
class VerbatimCheck:
    kept: list[dict]
    rejected: list[dict]

    @property
    def rejection_rate(self) -> float:
        total = len(self.kept) + len(self.rejected)
        return len(self.rejected) / total if total else 0.0


def validate_verbatims(verbatims: list[dict], source_text: str) -> VerbatimCheck:
    """Keep only quotes that genuinely appear in the source."""
    haystack = normalize(source_text)
    kept, rejected = [], []

    for v in verbatims or []:
        quote = (v.get("redacted_quote") or "").strip()
        if len(quote) < 8:
            rejected.append({**v, "reason": "too short to be evidence"})
            continue

        needle = normalize(quote)
        if needle in haystack:
            kept.append(v)
            continue

        # Models often quote a full turn including the speaker label, or trail off
        # with an ellipsis. Strip those artifacts and retry once before rejecting.
        stripped = re.sub(r"^(customer|agent)\s*(\([^)]*\))?\s*:\s*", "", needle)
        stripped = stripped.rstrip(". ").removesuffix("...")
        if len(stripped) >= 8 and stripped in haystack:
            kept.append({**v, "redacted_quote": quote})
            continue

        rejected.append({**v, "reason": "not found verbatim in source"})

    return VerbatimCheck(kept=kept, rejected=rejected)
