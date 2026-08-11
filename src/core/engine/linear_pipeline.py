"""Linear pipeline engine — refactored to extend ``Pipeline`` base class.

Functionally identical to ``pipeline_engine.pipeline.DataPipeline`` but
inherits shared lifecycle (target, writer, run, to_df, preview) from
the ``Pipeline`` ABC.

Topology::

    A → B → C → D → write
"""

from __future__ import annotations

from typing import Callable, Iterable, List, Optional, Union
import inspect

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.column import Column

from src.core.interfaces import (
    DataSource,
    DataFrameSource,
    Reader,
    Transformer,
    Validator,
    Verifier,
    Writer,
)
from src.core.join_operation import JoinConfig, JoinExecutor
from .pipeline_step import PipelineStep
from .pipeline_executor import PipelineExecutor

from .base import Pipeline


class DataPipeline(Pipeline):
    """Linear data pipeline with a fluent builder API.

    Processes a single ``DataFrame`` through an ordered sequence of steps:
    read → select → validate → join → transform → verify → select → write.

    Extends ``Pipeline`` to inherit shared target/writer/run/to_df/preview
    lifecycle.

    Example::

        (
            DataPipeline(spark)
            .from_source(SOURCE)
            .using(DeltaReader())
            .select_source_columns(["id", "name"])
            .validate_with(EmailValidator(["email"]))
            .validate_with(CountryValidator(["DE"]))
            .transform_with(MyTransformer())
            .to_target(TARGET)
            .write_with(DeltaWriter())
            .run()
        )
    """

    def __init__(self, spark: SparkSession, deep_debug: bool = False) -> None:
        """Initialise a linear pipeline.

        Args:
            spark: Active ``SparkSession``.
            deep_debug: Enable expensive row-count logging per step.
        """
        super().__init__(spark, deep_debug)
        self._df: Optional[DataFrame] = None
        self._source: Optional[dict] = None
        self._reader: Optional[Reader] = None
        self._source_columns: Optional[List[str]] = None
        self._target_columns: Optional[List[str]] = None
        self._pipeline_steps: List[PipelineStep] = []

    # -- Source --------------------------------------------------------------

    def from_source(self, source: Union[DataSource, dict]) -> DataPipeline:
        """Set the data source to read from.

        Args:
            source: Dictionary with 'path', 'table', or 'format' keys.

        Returns:
            ``self`` for method chaining.
        """
        self._source = source if isinstance(source, dict) else source.to_dict()
        return self

    def from_df(self, name: str, df: DataFrame) -> DataPipeline:
        """Set an existing DataFrame as the source.

        Args:
            name: Name of the DataFrame.
            df: PySpark DataFrame.

        Returns:
            ``self`` for method chaining.

        Raises:
            AssertionError: If *df* is not a DataFrame.
        """
        assert isinstance(df, DataFrame), "Input must be a Spark DataFrame"
        self._source = DataFrameSource(name=name if name else "Input Spark DataFrame", df=df).to_dict()
        return self

    def using(self, reader: Reader) -> DataPipeline:
        """Set the reader implementation.

        Args:
            reader: ``Reader`` implementation (CSVReader, DeltaReader, etc.).

        Returns:
            ``self`` for method chaining.

        Raises:
            ValueError: If a reader was already set.
        """
        if self._reader:
            raise ValueError("Reader already set. Multiple readers not supported for one datasource")
        self._reader = reader
        self._pipeline_steps.insert(0, PipelineStep(
            func=lambda spark, df, r=self._reader, src=self._source: r.read(spark, src),
            name=f"source({self._source.get('name', 'unknown_source')})",
            type="READ",
        ))
        return self

    # -- Column selection ----------------------------------------------------

    def select_source_columns(self, columns: List[str]) -> DataPipeline:
        """Select specific columns from the source after reading.

        Args:
            columns: Column names to project.

        Returns:
            ``self`` for method chaining.

        Raises:
            TypeError: If *columns* is not a list.
        """
        if not isinstance(columns, list):
            raise TypeError("Input must be a list of column names")
        self._source_columns = columns
        self._pipeline_steps.append(PipelineStep(
            func=lambda spark, df: df.select(*columns) if columns else df.select("*"),
            name="source",
            type="SELECT",
            metadata={"columns": columns},
        ))
        return self

    def select_target_columns(self, columns: Union[dict, List[str]]) -> DataPipeline:
        """Select specific columns to write to the target.

        Args:
            columns: Column names to project before writing. Accepts a list of
                column name strings or a dict whose keys are column names (as
                returned by ``MetadataConfig.get_columns()``).

        Returns:
            ``self`` for method chaining.

        Raises:
            TypeError: If *columns* is not a list or dict.
        """
        if isinstance(columns, dict):
            columns = list(columns.keys())
        if not isinstance(columns, list):
            raise TypeError("Input must be a list of column names")
        self._target_columns = columns
        self._pipeline_steps.append(PipelineStep(
            func=lambda spark, df: df.select(*columns),
            name="target",
            type="SELECT",
            metadata={"columns": columns},
        ))
        return self

    # -- Validators, Transformers, Verifiers ---------------------------------

    def validate_with(self, validators: Union[Validator, Iterable[Validator]]) -> DataPipeline:
        """Add one or more validators to the pipeline.

        Args:
            validators: Single ``Validator`` or iterable of validators.

        Returns:
            ``self`` for method chaining.

        Raises:
            TypeError: If input is not a Validator or iterable of Validators.
        """
        for val in self._to_list(validators, Validator, "Validator"):
            self._pipeline_steps.append(PipelineStep(
                func=lambda spark, df, v=val: v.validate(df),
                name=val.__class__.__name__,
                type="VALIDATE",
            ))
        return self

    def transform_with(self, transformers: Union[Transformer, Iterable[Transformer]]) -> DataPipeline:
        """Add one or more transformers to the pipeline.

        Args:
            transformers: Single ``Transformer`` or iterable of transformers.

        Returns:
            ``self`` for method chaining.

        Raises:
            TypeError: If input is not a Transformer or iterable of Transformers.
        """
        for trans in self._to_list(transformers, Transformer, "Transformer"):
            self._pipeline_steps.append(PipelineStep(
                func=lambda spark, df, t=trans: t.transform(df),
                name=trans.__class__.__name__,
                type="TRANSFORM",
            ))
        return self

    def verify_with(self, verifiers: Union[Verifier, Iterable[Verifier]]) -> DataPipeline:
        """Add one or more verifiers to the pipeline.

        Args:
            verifiers: Single ``Verifier`` or iterable of verifiers.

        Returns:
            ``self`` for method chaining.

        Raises:
            TypeError: If input is not a Verifier or iterable of Verifiers.
        """
        for ver in self._to_list(verifiers, Verifier, "Verifier"):
            self._pipeline_steps.append(PipelineStep(
                func=lambda spark, df, v=ver: v.verify(df),
                name=ver.__class__.__name__,
                type="VERIFY",
            ))
        return self

    # -- Join ----------------------------------------------------------------

    def join_with(
        self,
        other_source: Union[DataSource, dict],
        reader: Reader,
        on: Optional[Union[str, List[str], dict]] = None,
        join_expr: Optional[Union[str, Column, Callable[[str, str], Column]]] = None,
        how: str = "inner",
        select_columns: Optional[List[str]] = None,
        broadcast: bool = False,
        alias: Optional[str] = None,
        null_safe: bool = False,
        pre_filter: Optional[Union[str, Callable[[DataFrame], DataFrame]]] = None,
    ) -> DataPipeline:
        """Add a join operation to the pipeline.

        Args:
            other_source: Config dict for the secondary data source.
            reader: Reader for the secondary source.
            on: Join keys (str, list, or dict mapping).
            join_expr: Custom join predicate for advanced logic (for example OR).
                Supported forms:
                - SQL string with aliases `left` and `right`.
                  Example:
                  `"right.fin = left.VehicleIdentificationNumber OR "
                  "right.vin = left.VehicleIdentificationNumber"`
                - Spark `Column` expression.
                  Example:
                  `(col("right.fin") == col("left.VehicleIdentificationNumber")) |
                  (col("right.vin") == col("left.VehicleIdentificationNumber"))`
                - Callable returning a `Column` with signature
                  ``(left_alias, right_alias) -> Column``.
                  Example:
                  `lambda left_alias, right_alias: (
                      (col(f"{right_alias}.fin") == col(f"{left_alias}.VehicleIdentificationNumber")) |
                      (col(f"{right_alias}.vin") == col(f"{left_alias}.VehicleIdentificationNumber"))
                  )`
            how: Join type (inner, left, right, outer).
            select_columns: Columns to project from right side.
            broadcast: Enable broadcast join optimisation.
            alias: Alias for the right DataFrame.
            null_safe: Use null-safe equality for join keys.
            pre_filter: Filter applied to right DataFrame before joining.

        Returns:
            ``self`` for method chaining.
        """
        if on is None and join_expr is None:
            raise ValueError("Either 'on' or 'join_expr' must be provided for join_with().")

        _other_source = other_source if isinstance(other_source, dict) else other_source.to_dict()

        config = JoinConfig(
            other_source=_other_source, reader=reader, on=on, join_expr=join_expr, how=how,
            select_columns=select_columns, broadcast=broadcast,
            alias=alias, null_safe=null_safe, pre_filter=pre_filter,
        )
        executor = JoinExecutor(self._spark, self._logger, self._deep_debug)
        self._pipeline_steps.append(PipelineStep(
            func=lambda spark, df: executor.execute(df, config),
            name=config.name,
            type="JOIN",
            metadata={
                "how": config.how,
                "on": config.format_on(),
                "broadcast": config.broadcast,
                "null_safe": config.null_safe,
                "pre_filter": config.pre_filter if isinstance(config.pre_filter, str)
                    else "callable" if config.pre_filter else None,
                "select_columns": config.select_columns,
            },
        ))
        return self

    # -- Filter & Apply ------------------------------------------------------

    def filter(self, condition) -> DataPipeline:
        """Add a filter operation.

        Args:
            condition: SQL expression string or Column expression.

        Returns:
            ``self`` for method chaining.
        """
        self._pipeline_steps.append(PipelineStep(
            func=lambda spark, df: df.filter(condition) if condition else df,
            name=f"filter({condition})",
            type="FILTER",
        ))
        return self

    def apply(self, transform_func: Callable[[DataFrame], DataFrame]) -> DataPipeline:
        """Apply a custom transformation function (lambda or named).

        Args:
            transform_func: ``df -> df`` callable.

        Returns:
            ``self`` for method chaining.
        """
        name = self._infer_lambda_name(transform_func)
        self._pipeline_steps.append(PipelineStep(
            func=lambda spark, df: transform_func(df),
            name=name,
            type="CUSTOM_TRANSFORM",
        ))
        return self

    # -- Override: to_target (same signature as old DataPipeline) -------------

    def to_target(self, target: dict) -> DataPipeline:
        """Set the target table/location to write to.

        Args:
            target: Dictionary with 'table' or 'path' key.

        Returns:
            ``self`` for method chaining.
        """
        self._target = target
        return self

    def write_with(self, writer: Writer) -> DataPipeline:
        """Set the writer implementation.

        Args:
            writer: ``Writer`` implementation.

        Returns:
            ``self`` for method chaining.
        """
        if self._writer is not None:
            raise ValueError("Writer already set. Multiple writers not supported")
        self._writer = writer
        return self

    # -- Pipeline ABC implementation -----------------------------------------

    def _execute_core(self) -> DataFrame:
        """Execute all pipeline steps linearly and return the final DataFrame."""
        executor = PipelineExecutor(self._spark, self._logger, self._deep_debug)
        self._df = executor.execute(self._pipeline_steps)
        return self._df

    def _validate_before_run(self) -> None:
        """Ensure source, reader, target, and writer are all configured."""
        checks = {
            "_source": "No data source provided. Call 'from_source()' or 'from_df()'.",
            "_reader": "Reader not set. Use 'using()'.",
            "_target": "Target not set. Use 'to_target()'.",
            "_writer": "Writer not set. Use 'write_with()'.",
        }
        for attr, msg in checks.items():
            if not getattr(self, attr, None):
                raise ValueError(msg)

    def _validate_before_execute(self) -> None:
        """Ensure source and reader are configured (target/writer not needed)."""
        checks = {
            "_source": "No data source provided. Call 'from_source()' or 'from_df()'.",
            "_reader": "Reader not set. Use 'using()'.",
        }
        for attr, msg in checks.items():
            if not getattr(self, attr, None):
                raise ValueError(msg)

    def _write_output(self, result: DataFrame) -> None:
        """Append a write step and re-execute (matches original behaviour)."""
        if self._target is not None and self._writer is not None:
            # The write step was appended during run() in the original —
            # here we call the writer directly post-execution.
            self._writer.write(result, self._target)

    # -- Private helpers -----------------------------------------------------

    @staticmethod
    def _to_list(items, expected_type, type_name: str) -> list:
        """Normalise a single item or iterable into a list.

        Args:
            items: Single instance or iterable.
            expected_type: ABC type to check against.
            type_name: Human-readable name for error messages.

        Returns:
            List of items.

        Raises:
            TypeError: If items is neither the expected type nor an iterable.
        """
        if isinstance(items, expected_type):
            return [items]
        if isinstance(items, (list, tuple, set)):
            return list(items)
        raise TypeError(f"Input must be a {type_name} or an Iterable of {type_name}s")

    @staticmethod
    def _infer_lambda_name(func: Callable) -> str:
        """Best-effort name extraction for lambda functions."""
        try:
            source = inspect.getsource(func).strip()
            return source.replace("lambda df:", "").strip()
        except Exception:
            return "<lambda>"