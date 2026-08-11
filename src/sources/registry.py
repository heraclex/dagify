"""YAML-backed registry for named sources."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml


class SourceRegistry:
    """Load source definitions from YAML files."""

    def __init__(self, registry_path: str | Path | None = None) -> None:
        """Initialize registry from directory or file."""
        self.registry_path = Path(registry_path) if registry_path else Path(__file__).parent / "registry"
        self._sources = self._load(self.registry_path)

    def get(self, name: str) -> dict[str, Any] | None:
        """Return a source by name or None."""
        return self._sources.get(name)

    def require(self, name: str) -> dict[str, Any]:
        """Return a source by name or raise a helpful error."""
        source = self.get(name)
        if source is None:
            raise KeyError(f"Source '{name}' not found. Available: {sorted(self._sources)}")
        return source

    def list_names(self) -> list[str]:
        """Return all known source names."""
        return sorted(self._sources)

    def _load(self, path: Path) -> dict[str, Any]:
        """Load one YAML file or all YAML files in a directory."""
        if not path.exists():
            return {}
        if path.is_file():
            return yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        merged: dict[str, Any] = {}
        for file_path in sorted(path.glob("*.yml")):
            data = yaml.safe_load(file_path.read_text(encoding="utf-8")) or {}
            duplicates = set(merged) & set(data)
            if duplicates:
                raise ValueError(f"Duplicate source keys {sorted(duplicates)} in {file_path}")
            merged.update(data)
        return merged

