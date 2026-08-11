"""Delta writer implementation."""

from __future__ import annotations

from pyspark.sql import DataFrame

from modular_pipeline.core.interfaces import Writer


class DeltaWriter(Writer):
    """Write a DataFrame to Delta by table or path."""

    def write(self, df: DataFrame, target: dict) -> DataFrame:
        """Persist to Delta and return the input DataFrame."""
        mode = target.get("mode", "append")
        writer = df.write.format("delta").mode(mode)
        if mode == "overwrite":
            writer = writer.option("overwriteSchema", "true")
        if target.get("table"):
            writer.saveAsTable(target["table"])
        elif target.get("path"):
            writer.save(target["path"])
        else:
            raise ValueError("DeltaWriter requires target['table'] or target['path']")
        return df

