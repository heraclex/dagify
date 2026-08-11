"""In-memory writer for tests and examples."""

from __future__ import annotations

from pyspark.sql import DataFrame

from modular_pipeline.core.interfaces import Writer


class MemoryWriter(Writer):
    """Writer that stores the last DataFrame in memory."""

    last_df: DataFrame | None = None
    last_target: dict | None = None

    def write(self, df: DataFrame, target: dict) -> DataFrame:
        """Store DataFrame and target on the instance."""
        self.last_df = df
        self.last_target = target
        return df

