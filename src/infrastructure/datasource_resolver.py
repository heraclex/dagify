"""Environment-aware datasource resolver."""

from __future__ import annotations

from dataclasses import dataclass

from modular_pipeline.core.interfaces import DataSource
from modular_pipeline.sources.registry import SourceRegistry


@dataclass(frozen=True)
class EnvironmentConfig:
    """Runtime environment settings."""

    environment: str = "dev"
    catalog: str | None = None

    @property
    def uses_catalog(self) -> bool:
        """Return true when a catalog should prefix resolved table names."""
        return bool(self.catalog)


class DataSourceResolver:
    """Resolve source names to DataSource objects."""

    def __init__(self, config: EnvironmentConfig, registry: SourceRegistry | None = None) -> None:
        """Initialize resolver."""
        self.config = config
        self.registry = registry or SourceRegistry()

    def resolve(self, schema: str, table: str, format_type: str = "delta") -> DataSource:
        """Resolve by convention."""
        location = f"{self.config.catalog}.{schema}.{table}" if self.config.uses_catalog else f"/mnt/{schema}/{table}"
        return DataSource(name=table, location=location, format_type=format_type)

    def resolve_named(self, name: str) -> DataSource:
        """Resolve a named source from registry."""
        entry = self.registry.require(name)
        if entry.get("path"):
            return DataSource(name=name, location=entry["path"], format_type=entry.get("format", "delta"))
        return self.resolve(entry["schema"], entry["table"], entry.get("format", "delta"))

