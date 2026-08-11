"""Linear fluent pipeline for simple read-transform-write flows."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any, Callable

from pyspark.sql import DataFrame

from modular_pipeline.core.engine.base import Pipeline
from modular_pipeline.core.engine.pipeline_executor import PipelineExecutor
from modular_pipeline.core.engine.pipeline_step import PipelineStep
from modular_pipeline.core.interfaces import (
    DataFrameSource,
    DataSource,
    Reader,
    Transformer,
    Validator,
    Verifier,
)


class DataPipeline(Pipeline):
    """Linear data pipeline with a readable fluent API."""

    def __init__(self, spark: Any, deep_debug: bool = False) -> None:
        """Initialize a linear pipeline."""
        super().__init__(spark, deep_debug)
        self._source: dict[str, Any] | None = None
        self._reader: Reader | None = None
        self._steps: list[PipelineStep] = []

    def from_source(self, source: DataSource | dict[str, Any]) -> "DataPipeline":
        """Set datasource config."""
        self._source = source if isinstance(source, dict) else source.to_dict()
        return self

    def from_df(self, name: str, df: DataFrame) -> "DataPipeline":
        """Use an existing DataFrame as input."""
        self._source = DataFrameSource(name, df).to_dict()
        return self

    def using(self, reader: Reader) -> "DataPipeline":
        """Set reader implementation."""
        if self._source is None:
            raise ValueError("Call from_source() or from_df() before using()")
        if self._reader is not None:
            raise ValueError("Reader already configured")
        self._reader = reader
        source = self._source
        self._steps.insert(
            0,
            PipelineStep(
                name=f"read:{source.get('name', 'source')}",
                step_type="READ",
                func=lambda spark, _df, r=reader, s=source: r.read(spark, s),
            ),
        )
        return self

    def select_source_columns(self, columns: list[str]) -> "DataPipeline":
        """Select input columns."""
        self._steps.append(
            PipelineStep(
                name="select_source_columns",
                step_type="SELECT",
                func=lambda _spark, df, c=columns: df.select(*c),
                metadata={"columns": columns},
            )
        )
        return self

    def validate_with(self, validators: Validator | Iterable[Validator]) -> "DataPipeline":
        """Append one or more validators."""
        for validator in self._normalize(validators, Validator, "Validator"):
            self._steps.append(
                PipelineStep(
                    name=validator.__class__.__name__,
                    step_type="VALIDATE",
                    func=lambda _spark, df, v=validator: v.validate(df),
                )
            )
        return self

    def transform_with(self, transformers: Transformer | Iterable[Transformer]) -> "DataPipeline":
        """Append one or more transformers."""
        for transformer in self._normalize(transformers, Transformer, "Transformer"):
            self._steps.append(
                PipelineStep(
                    name=transformer.__class__.__name__,
                    step_type="TRANSFORM",
                    func=lambda _spark, df, t=transformer: t.transform(df),
                )
            )
        return self

    def verify_with(self, verifiers: Verifier | Iterable[Verifier]) -> "DataPipeline":
        """Append one or more verifiers."""
        for verifier in self._normalize(verifiers, Verifier, "Verifier"):
            self._steps.append(
                PipelineStep(
                    name=verifier.__class__.__name__,
                    step_type="VERIFY",
                    func=lambda _spark, df, v=verifier: v.verify(df),
                )
            )
        return self

    def filter(self, condition: str | Callable[[DataFrame], DataFrame]) -> "DataPipeline":
        """Append a filter step."""
        if callable(condition):
            func = lambda _spark, df, c=condition: c(df)
        else:
            func = lambda _spark, df, c=condition: df.filter(c)
        self._steps.append(PipelineStep(name="filter", step_type="FILTER", func=func))
        return self

    def apply(self, func: Callable[[DataFrame], DataFrame], name: str = "custom") -> "DataPipeline":
        """Append a custom DataFrame transformation."""
        self._steps.append(
            PipelineStep(
                name=name,
                step_type="CUSTOM",
                func=lambda _spark, df, f=func: f(df),
            )
        )
        return self

    def _execute_core(self) -> DataFrame:
        """Execute all configured steps."""
        return PipelineExecutor(self._spark, self._logger, self._deep_debug).execute(self._steps)

    def _validate_before_run(self) -> None:
        """Validate settings needed for execution and write."""
        self._validate_before_execute()
        if self._target is None:
            raise ValueError("Target is required for run()")
        if self._writer is None:
            raise ValueError("Writer is required for run()")

    def _validate_before_execute(self) -> None:
        """Validate settings needed for execution."""
        if self._source is None:
            raise ValueError("Source is required")
        if self._reader is None:
            raise ValueError("Reader is required")

    @staticmethod
    def _normalize(value: Any, expected_type: type, label: str) -> list[Any]:
        """Normalize a single component or iterable of components."""
        if isinstance(value, expected_type):
            return [value]
        if isinstance(value, Iterable):
            values = list(value)
            if all(isinstance(item, expected_type) for item in values):
                return values
        raise TypeError(f"Expected {label} or iterable of {label}")

