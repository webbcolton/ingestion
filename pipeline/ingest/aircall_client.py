"""Aircall Public API client.

Two constraints from the API drive this design:
  * Recording URLs expire ~10 minutes after they are issued, so the caller must
    download audio in the same pass that lists the call. There is no "fetch it
    later" path.
  * The API is rate limited (60 req/min). We pace requests and honor 429s.
"""
from __future__ import annotations

import time
from collections.abc import Iterator
from datetime import datetime

import httpx
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from pipeline.config import settings
from pipeline.util import log

RETRYABLE = (httpx.TransportError, httpx.HTTPStatusError)


class AircallClient:
    def __init__(self, min_interval: float = 1.05) -> None:
        if not (settings.aircall_api_id and settings.aircall_api_token):
            raise RuntimeError("AIRCALL_API_ID / AIRCALL_API_TOKEN are not set")
        self._client = httpx.Client(
            base_url=settings.aircall_base_url,
            auth=(settings.aircall_api_id, settings.aircall_api_token),
            timeout=httpx.Timeout(60.0, connect=15.0),
        )
        self._min_interval = min_interval  # ~57 req/min, just under the limit
        self._last_call = 0.0

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> AircallClient:
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def _pace(self) -> None:
        elapsed = time.monotonic() - self._last_call
        if elapsed < self._min_interval:
            time.sleep(self._min_interval - elapsed)
        self._last_call = time.monotonic()

    @retry(
        retry=retry_if_exception_type(RETRYABLE),
        wait=wait_exponential(multiplier=2, min=2, max=60),
        stop=stop_after_attempt(5),
        reraise=True,
    )
    def get(self, path: str, **params) -> dict:
        self._pace()
        resp = self._client.get(path, params=params or None)
        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", "10"))
            log.warning("aircall 429, sleeping %ss", retry_after)
            time.sleep(retry_after)
            resp.raise_for_status()
        resp.raise_for_status()
        return resp.json()

    def iter_calls(
        self, start: datetime, end: datetime, per_page: int = 50
    ) -> Iterator[dict]:
        """Page through calls in [start, end). Aircall wants unix seconds."""
        page = 1
        while True:
            payload = self.get(
                "/calls",
                **{
                    "from": int(start.timestamp()),
                    "to": int(end.timestamp()),
                    "per_page": per_page,
                    "page": page,
                    "order": "asc",
                },
            )
            calls = payload.get("calls") or []
            yield from calls
            meta = payload.get("meta") or {}
            if not calls or not meta.get("next_page_link"):
                return
            page += 1

    def download_recording(self, url: str, dest) -> int:
        """Stream a recording to disk. Must run within ~10 minutes of the URL
        being issued, which is why this lives next to the listing call."""
        self._pace()
        bytes_written = 0
        with self._client.stream("GET", url, timeout=300.0) as resp:
            resp.raise_for_status()
            with open(dest, "wb") as fh:
                for chunk in resp.iter_bytes(chunk_size=65536):
                    fh.write(chunk)
                    bytes_written += len(chunk)
        return bytes_written
