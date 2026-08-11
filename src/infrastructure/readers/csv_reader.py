"""CSV reader implementation."""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame

from modular_pipeline.core.interfaces import Reader


class CSVReader(Reader):
    """Read CSV files."""

    def read(self, spark: Any, datasource: dict[str, Any]) -> DataFrame:
        """Read CSV from datasource path."""
        path = datasource.get("path")
        if not path:
            raise ValueError("CSVReader requires datasource['path']")
        return spark.read.options(**datasource.get("options", {})).csv(path)

