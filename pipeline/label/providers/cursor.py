"""Cursor CLI provider (headless / print mode).

Runs `cursor-agent -p --output-format json`, which gives programmatic access to
whatever models your Cursor subscription allows — including GPT-5.6 Sol.

Honest limitation, worth knowing before you point this at a backfill: cursor-agent
is an agentic coding CLI, not an inference endpoint. Each invocation spawns an
agent loop with seconds of process overhead, no prompt caching, and no structured
output guarantee. It is well suited to the calibration loop (tens to hundreds of
items) and poorly suited to ~6,000 items/month. Calibrate here, then switch
MODEL_PROVIDER=openai for the backfill.
"""
from __future__ import annotations

import json
import subprocess

from pipeline.config import settings
from pipeline.label.providers.base import ModelProvider
from pipeline.util import log


class CursorProvider(ModelProvider):
    name = "cursor"

    def __init__(self, timeout: int = 300) -> None:
        self.timeout = timeout
        self.model = settings.cursor_model
        self.binary = settings.cursor_binary

    def complete(self, system: str, user: str, max_tokens: int = 4096) -> str:
        # cursor-agent takes a single prompt, so system and user are concatenated
        # with a clear boundary.
        prompt = f"{system}\n\n{'=' * 60}\n\n{user}"
        # Headless runs cannot answer the interactive workspace-trust prompt.
        # Ask mode also keeps labeling read-only: it needs model inference, not
        # the coding agent's shell and file-editing tools.
        cmd = [
            self.binary,
            "-p",
            "--trust",
            "--mode",
            "ask",
            "--output-format",
            "json",
        ]
        if self.model:
            cmd += ["--model", self.model]
        cmd.append(prompt)

        try:
            proc = subprocess.run(
                cmd, capture_output=True, text=True,
                timeout=self.timeout, check=False,
            )
        except FileNotFoundError as exc:
            raise RuntimeError(
                f"{self.binary!r} not found on PATH. Install the Cursor CLI or set "
                f"MODEL_PROVIDER to 'openai' or 'stub'."
            ) from exc
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError(f"cursor-agent timed out after {self.timeout}s") from exc

        if proc.returncode != 0:
            raise RuntimeError(
                f"cursor-agent exited {proc.returncode}: {(proc.stderr or '')[:400]}"
            )
        return _extract_text(proc.stdout)


def _extract_text(stdout: str) -> str:
    """Pull the assistant's final text out of cursor-agent's JSON envelope.

    The envelope shape has moved between CLI versions, so we try the documented
    keys and fall back to raw stdout rather than hard-failing a labeling run on a
    CLI upgrade.
    """
    stdout = (stdout or "").strip()
    if not stdout:
        raise ValueError("cursor-agent produced no output")

    try:
        payload = json.loads(stdout)
    except json.JSONDecodeError:
        # stream-json emits one event per line; the last result event wins.
        for line in reversed(stdout.splitlines()):
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(event, dict) and event.get("type") in ("result", "assistant"):
                text = _from_event(event)
                if text:
                    return text
        return stdout

    if isinstance(payload, dict):
        text = _from_event(payload)
        if text:
            return text
        log.debug("unrecognized cursor-agent envelope keys: %s", list(payload))
    return stdout


def _from_event(event: dict) -> str | None:
    for key in ("result", "text", "response", "content", "message"):
        value = event.get(key)
        if isinstance(value, str) and value.strip():
            return value
        if isinstance(value, dict):
            inner = value.get("content") or value.get("text")
            if isinstance(inner, str) and inner.strip():
                return inner
            if isinstance(inner, list):
                parts = [
                    b.get("text", "") for b in inner
                    if isinstance(b, dict) and b.get("text")
                ]
                if parts:
                    return "".join(parts)
    return None
