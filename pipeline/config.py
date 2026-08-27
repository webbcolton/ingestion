"""Central configuration. Everything is env-driven; nothing is hardcoded."""
from __future__ import annotations

from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

REPO_ROOT = Path(__file__).resolve().parent.parent


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=(REPO_ROOT / ".env"), env_file_encoding="utf-8", extra="ignore"
    )

    # ---- local database (system of record; holds PII) ----
    postgres_user: str = "insights"
    postgres_password: str = "insights"
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "aircall_insights"

    # ---- Aircall ----
    aircall_api_id: str = ""
    aircall_api_token: str = ""
    aircall_base_url: str = "https://api.aircall.io/v1"
    aircall_webhook_token: str = ""  # shared secret we require on the webhook route

    # ---- HubSpot ----
    hubspot_access_token: str = ""
    hubspot_base_url: str = "https://api.hubapi.com"

    # ---- ElevenLabs Scribe ----
    elevenlabs_api_key: str = ""
    elevenlabs_base_url: str = "https://api.elevenlabs.io/v1"
    scribe_model_id: str = "scribe_v2"

    # ---- labeling model ----
    model_provider: str = "stub"  # stub | cursor | openai
    openai_api_key: str = ""
    openai_model: str = "gpt-5.6-sol"
    cursor_binary: str = "cursor-agent"
    cursor_model: str = "gpt-5.6-sol-high"
    label_concurrency: int = 4

    # ---- publish target (redacted only) ----
    supabase_url: str = ""
    supabase_service_key: str = ""

    # ---- behavior ----
    min_call_seconds: int = 30  # skip shorter calls unless voicemail
    sms_thread_gap_hours: int = 24  # gap that starts a new thread
    recordings_dir: Path = Field(default=REPO_ROOT / "data" / "recordings")
    exports_dir: Path = Field(default=REPO_ROOT / "data" / "exports")

    @property
    def dsn(self) -> str:
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


settings = Settings()
