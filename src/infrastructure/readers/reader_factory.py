"""Reader factory."""

from __future__ import annotations

from modular_pipeline.core.interfaces import Reader
from modular_pipeline.infrastructure.readers.csv_reader import CSVReader
from modular_pipeline.infrastructure.readers.delta_reader import DeltaReader
from modular_pipeline.infrastructure.readers.in_memory_reader import InMemoryReader


class ReaderFactory:
    """Create readers by format name."""

    _registry: dict[str, type[Reader]] = {
        "csv": CSVReader,
        "dataframe": InMemoryReader,
        "delta": DeltaReader,
    }

    @classmethod
    def create(cls, format_type: str) -> Reader:
        """Create a reader for the provided format."""
        try:
            return cls._registry[format_type.lower()]()
        except KeyError as exc:
            raise ValueError(f"Unsupported reader format: {format_type}") from exc

