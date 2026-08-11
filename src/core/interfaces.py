"""Small contracts used to compose reusable PySpark data pipelines."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any

from pyspark.sql import DataFrame


class Reader(ABC):
    """Read a DataFrame from a configured source."""

    @abstractmethod
    def read(self, spark: Any, datasource: dict[str, Any]) -> DataFrame:
        """Read data using the provided Spark session and datasource config."""


class Validator(ABC):
    """Filter or reject invalid rows."""

    @abstractmethod
    def validate(self, df: DataFrame) -> DataFrame:
        """Return a valid subset of the input DataFrame."""


class Transformer(ABC):
    """Transform values or schema."""

    @abstractmethod
    def transform(self, df: DataFrame) -> DataFrame:
        """Return a transformed DataFrame."""


class Verifier(ABC):
    """Verify data quality without changing the DataFrame."""

    @abstractmethod
    def verify(self, df: DataFrame) -> DataFrame:
        """Return the input DataFrame or raise an exception."""


class Writer(ABC):
    """Persist a DataFrame to a configured target."""

    @abstractmethod
    def write(self, df: DataFrame, target: dict[str, Any]) -> DataFrame:
        """Persist the DataFrame and return it."""


@dataclass(frozen=True)
class DataSource:
    """Generic datasource configuration.

    `location` is treated as a filesystem path when it looks like a path;
    otherwise it is treated as a Spark table name.
    """

    name: str
    location: str
    format_type: str
    options: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Return a reader-friendly dictionary."""
        is_path = self.location.startswith(("/", "dbfs:", "s3:", "abfss:", "file:"))
        return {
            "name": self.name,
            "path": self.location if is_path else None,
            "table": None if is_path else self.location,
            "format": self.format_type,
            "options": dict(self.options),
        }


@dataclass(frozen=True)
class DataFrameSource:
    """Wrap an existing DataFrame so it can be used as a pipeline source."""

    name: str
    df: DataFrame

    def to_dict(self) -> dict[str, Any]:
        """Return an in-memory datasource dictionary."""
        return {"name": self.name, "format": "dataframe", "df": self.df}


@dataclass(frozen=True)
class TargetTable:
    """Generic write target configuration."""

    name: str
    location: str
    mode: str = "append"
    options: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Return a writer-friendly dictionary."""
        is_path = self.location.startswith(("/", "dbfs:", "s3:", "abfss:", "file:"))
        return {
            "name": self.name,
            "path": self.location if is_path else None,
            "table": None if is_path else self.location,
            "mode": self.mode,
            **dict(self.options),
        }

