"""Writer factory."""

from __future__ import annotations

from modular_pipeline.core.interfaces import Writer
from modular_pipeline.infrastructure.writers.delta_writer import DeltaWriter
from modular_pipeline.infrastructure.writers.memory_writer import MemoryWriter


class WriterFactory:
    """Create writers by format name."""

    _registry: dict[str, type[Writer]] = {
        "delta": DeltaWriter,
        "memory": MemoryWriter,
    }

    @classmethod
    def create(cls, format_type: str) -> Writer:
        """Create a writer for the provided format."""
        try:
            return cls._registry[format_type.lower()]()
        except KeyError as exc:
            raise ValueError(f"Unsupported writer format: {format_type}") from exc

