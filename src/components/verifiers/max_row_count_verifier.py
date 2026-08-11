"""Generic reusable validators and transformers for examples and tests."""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, concat_ws, sha2

from core.interfaces import Transformer, Validator, Verifier



class MaxRowCountVerifier(Verifier):
    """Fail when a DataFrame exceeds a configured row count."""

    def __init__(self, max_rows: int) -> None:
        """Initialize with an inclusive max row threshold."""
        self.max_rows = max_rows

    def verify(self, df: DataFrame) -> DataFrame:
        """Verify row count is within the configured threshold."""
        count = df.count()
        if count > self.max_rows:
            raise ValueError(f"Expected at most {self.max_rows} rows, got {count}")
        return df

