from pipeline.config import settings
from pipeline.label.providers.base import ModelProvider, extract_json


def get_provider(name: str | None = None) -> ModelProvider:
    name = (name or settings.model_provider or "stub").lower()
    if name == "stub":
        from pipeline.label.providers.stub import StubProvider

        return StubProvider()
    if name == "cursor":
        from pipeline.label.providers.cursor import CursorProvider

        return CursorProvider()
    if name == "openai":
        from pipeline.label.providers.openai_provider import OpenAIProvider

        return OpenAIProvider()
    raise ValueError(f"unknown MODEL_PROVIDER {name!r} (expected stub|cursor|openai)")


__all__ = ["ModelProvider", "extract_json", "get_provider"]
