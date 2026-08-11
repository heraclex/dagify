"""Shared lifecycle for pipeline implementations."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

from pyspark.sql import DataFrame

from modular_pipeline.core.interfaces import Writer
from modular_pipeline.utils.pipeline_logger import PipelineLogger


class Pipeline(ABC):
    """Base class shared by linear and DAG pipelines."""

    def __init__(self, spark: Any, deep_debug: bool = False) -> None:
        """Initialize shared state."""
        self._spark = spark
        self._deep_debug = deep_debug
        self._logger = PipelineLogger(self.__class__.__name__)
        self._target: dict[str, Any] | None = None
        self._writer: Writer | None = None

    def to_target(self, target: dict[str, Any]) -> "Pipeline":
        """Set the write target."""
        self._target = target
        return self

    def write_with(self, writer: Writer) -> "Pipeline":
        """Set the writer strategy."""
        if self._writer is not None:
            raise ValueError("Writer already configured")
        self._writer = writer
        return self

    def run(self) -> DataFrame:
        """Execute and write the output."""
        self._validate_before_run()
        result = self._execute_core()
        if self._target is not None and self._writer is not None:
            self._writer.write(result, self._target)
        return result

    def to_df(self) -> DataFrame:
        """Execute without writing."""
        self._validate_before_execute()
        return self._execute_core()

    def preview(self, rows: int = 10) -> DataFrame:
        """Execute and print a small preview."""
        df = self.to_df()
        df.show(rows, truncate=False)
        return df

    @abstractmethod
    def _execute_core(self) -> DataFrame:
        """Run the concrete pipeline implementation."""

    @abstractmethod
    def _validate_before_run(self) -> None:
        """Validate settings required for `run`."""

    @abstractmethod
    def _validate_before_execute(self) -> None:
        """Validate settings required for `to_df`."""

