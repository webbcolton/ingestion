"""Load taxonomy.yaml and expose the valid value sets.

The same object builds the prompt and validates the model's output, so the model
can never return a label the taxonomy does not define.
"""
from __future__ import annotations

import functools
from dataclasses import dataclass
from pathlib import Path

import yaml

TAXONOMY_PATH = Path(__file__).parent / "taxonomy.yaml"


@dataclass
class Taxonomy:
    raw: dict

    @property
    def version(self) -> str:
        return self.raw["version"]

    @property
    def interaction_classes(self) -> list[str]:
        return [c["id"] for c in self.raw["interaction_classes"]]

    @property
    def substantive_classes(self) -> set[str]:
        return {c["id"] for c in self.raw["interaction_classes"] if c.get("substantive")}

    @property
    def parties(self) -> list[str]:
        return [p["id"] for p in self.raw["parties"]]

    @property
    def surfaces(self) -> list[str]:
        return [s["id"] for s in self.raw["surfaces"]]

    @property
    def sub_surfaces(self) -> list[str]:
        out = []
        for s in self.raw["surfaces"]:
            out.extend(ss["id"] for ss in (s.get("sub_surfaces") or []))
        return out

    @property
    def themes(self) -> list[str]:
        return [t["id"] for t in self.raw["themes"]]

    @property
    def automation_types(self) -> list[str]:
        return [a["id"] for a in self.raw["automation_types"]]

    @property
    def severities(self) -> list[str]:
        return [s["id"] for s in self.raw["severities"]]

    def sub_surfaces_for(self, surface: str) -> list[str]:
        for s in self.raw["surfaces"]:
            if s["id"] == surface:
                return [ss["id"] for ss in (s.get("sub_surfaces") or [])]
        return []

    def theme(self, theme_id: str) -> dict | None:
        return next((t for t in self.raw["themes"] if t["id"] == theme_id), None)


@functools.lru_cache(maxsize=1)
def load_taxonomy(path: str | Path = TAXONOMY_PATH) -> Taxonomy:
    return Taxonomy(raw=yaml.safe_load(Path(path).read_text()))
