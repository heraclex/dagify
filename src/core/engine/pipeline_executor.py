"""Execution engine for linear pipelines."""

from __future__ import annotations

import time
from collections.abc import Sequence
from typing import Any

from pyspark.sql import DataFrame

from modular_pipeline.core.engine.pipeline_step import PipelineStep
from modular_pipeline.utils.pipeline_logger import PipelineLogger


class PipelineExecutor:
    """Execute pipeline steps sequentially with structured logging."""

    def __init__(self, spark: Any, logger: PipelineLogger, deep_debug: bool = False) -> None:
        """Initialize executor."""
        self.spark = spark
        self.logger = logger
        self.deep_debug = deep_debug

    def execute(self, steps: Sequence[PipelineStep], initial_df: DataFrame | None = None) -> DataFrame:
        """Execute all steps and return the final DataFrame."""
        df = initial_df
        for step in steps:
            df = self._run_step(step, df)
        if df is None:
            raise ValueError("Pipeline produced no DataFrame")
        return df

    def _run_step(self, step: PipelineStep, df: DataFrame | None) -> DataFrame:
        """Execute one step."""
        start = time.time()
        self.logger.info(f"Starting {step.step_type}: {step.name}")
        result = step.func(self.spark, df)
        if self.deep_debug:
            self.logger.info(f"{step.name}: columns={result.columns}, rows={result.count()}")
        self.logger.info(f"Completed {step.step_type}: {step.name} in {time.time() - start:.2f}s")
        return result

