

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame

from core.interfaces import Validator

class DropNullsValidator(Validator):
    """Filter rows where selected columns are null."""

    def __init__(self, columns: Sequence[str]) -> None:
        """Initialize with columns that must be non-null."""
        self.columns = list(columns)

    def validate(self, df: DataFrame) -> DataFrame:
        """Drop rows containing nulls in configured columns."""
        return df.dropna(subset=self.columns)