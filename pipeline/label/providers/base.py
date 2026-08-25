"""Model provider interface.

The labeling layer never talks to a vendor directly. Two reasons this matters
here: the calibration loop runs on Cursor CLI (what is available today) while a
6-month backfill realistically needs a direct API, and swapping between them
must not touch prompts, schema, or validation.
"""
from __future__ import annotations

import json
import re
from abc import ABC, abstractmethod

_FENCE = re.compile(r"```(?:json)?\s*(.*?)\s*```", re.DOTALL)


class ModelProvider(ABC):
    name: str = "base"

    @abstractmethod
    def complete(self, system: str, user: str, max_tokens: int = 4096) -> str:
        """Return the model's raw text response."""

    def complete_json(self, system: str, user: str, max_tokens: int = 4096) -> dict:
        raw = self.complete(system, user, max_tokens=max_tokens)
        return extract_json(raw)


def extract_json(text: str) -> dict:
    """Pull a JSON object out of a model response.

    Models wrap JSON in fences or add a sentence of preamble despite being told
    not to. Rather than fail the row, we recover the object; only genuinely
    unparseable output raises.
    """
    if not text:
        raise ValueError("empty model response")

    fenced = _FENCE.search(text)
    if fenced:
        text = fenced.group(1)

    text = text.strip()
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        pass

    start = text.find("{")
    end = text.rfind("}")
    if start != -1 and end > start:
        try:
            return json.loads(text[start : end + 1])
        except json.JSONDecodeError as exc:
            raise ValueError(f"could not parse JSON from model output: {exc}") from exc
    raise ValueError(f"no JSON object found in model output: {text[:200]!r}")
