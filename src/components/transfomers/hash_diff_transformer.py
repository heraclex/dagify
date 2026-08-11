from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, concat_ws, sha2

from core.interfaces import Transformer, Validator, Verifier



class HashDiffTransformer(Transformer):
    """Add a deterministic hash column over selected business columns."""

    def __init__(self, columns: Sequence[str], output_column: str = "hash_diff") -> None:
        """Initialize transformer.

        Args:
            columns: Columns to hash.
            output_column: Name of the hash output column.
        """
        self.columns = list(columns)
        self.output_column = output_column

    def transform(self, df: DataFrame) -> DataFrame:
        """Add SHA-256 hash over the selected columns."""
        if self.output_column in df.columns:
            df = df.drop(self.output_column)
        return df.withColumn(
            self.output_column,
            sha2(concat_ws("||", *[col(c).cast("string") for c in self.columns]), 256),
        )