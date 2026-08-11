from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, concat_ws, sha2

from core.interfaces import Transformer, Validator, Verifier


class RequiredColumnsValidator(Validator):
    """Fail when required columns are missing."""

    def __init__(self, required_columns: Sequence[str]) -> None:
        """Initialize the validator.

        Args:
            required_columns: Column names that must exist in the DataFrame.
        """
        self.required_columns = list(required_columns)

    def validate(self, df: DataFrame) -> DataFrame:
        """Validate that all required columns are present."""
        missing = sorted(set(self.required_columns) - set(df.columns))
        if missing:
            raise ValueError(f"Missing required column(s): {missing}")
        return df