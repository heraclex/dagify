"""Delta reader implementation."""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame

from modular_pipeline.core.interfaces import Reader


class DeltaReader(Reader):
    """Read Delta data by path or table name."""

    def read(self, spark: Any, datasource: dict[str, Any]) -> DataFrame:
        """Read from `path` when present, otherwise from `table`."""
        path = datasource.get("path")
        table = datasource.get("table")
        options = datasource.get("options", {})
        if not path and not table:
            raise ValueError("DeltaReader requires either 'path' or 'table'")
        reader = spark.read.format("delta")
        if options:
            reader = reader.options(**options)
        return reader.load(path) if path else reader.table(table)

