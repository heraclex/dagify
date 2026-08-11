"""Reader for existing DataFrames."""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame

from modular_pipeline.core.interfaces import Reader


class InMemoryReader(Reader):
    """Return the DataFrame stored in a DataFrameSource dictionary."""

    def read(self, spark: Any, datasource: dict[str, Any]) -> DataFrame:
        """Read an in-memory DataFrame."""
        if "df" not in datasource:
            raise ValueError("InMemoryReader requires datasource['df']")
        return datasource["df"]

