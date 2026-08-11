"""DAG pipeline for branching, merging, and reusable intermediate outputs."""

from __future__ import annotations

from typing import Any, Callable

from pyspark.sql import DataFrame

from modular_pipeline.core.engine.base import Pipeline
from modular_pipeline.core.engine.graph_describer import GraphDescriber
from modular_pipeline.core.engine.graph_executor import GraphExecutor
from modular_pipeline.core.engine.graph_node import GraphNode
from modular_pipeline.core.engine.pipeline_step import PipelineStep
from modular_pipeline.core.interfaces import DataFrameSource, DataSource, Reader, Transformer, Validator, Verifier


class PipelineGraph(Pipeline):
    """Fluent DAG builder for multi-source pipelines."""

    def __init__(
        self,
        spark: Any,
        deep_debug: bool = False,
        parallel: bool = False,
        max_workers: int | None = None,
    ) -> None:
        """Initialize a graph pipeline."""
        super().__init__(spark, deep_debug)
        self._nodes: dict[str, GraphNode] = {}
        self._target_node: str | None = None
        self._parallel = parallel
        self._max_workers = max_workers

    def read_source(
        self,
        name: str,
        source: DataSource | dict[str, Any],
        reader: Reader,
        select_columns: list[str] | None = None,
    ) -> "PipelineGraph":
        """Register a root node that reads from a configured source."""
        source_dict = source if isinstance(source, dict) else source.to_dict()

        def read(ctx: dict[str, DataFrame], spark: Any) -> DataFrame:
            df = reader.read(spark, source_dict)
            return df.select(*select_columns) if select_columns else df

        return self._register(name, read, [], "READ", {"source": source_dict.get("name")})

    def from_df(self, name: str, df: DataFrame) -> "PipelineGraph":
        """Register a root node from an existing DataFrame."""
        source = DataFrameSource(name, df).to_dict()
        return self.read_source(name, source, reader=_InlineDataFrameReader())

    def add_node(
        self,
        name: str,
        func: Callable[[dict[str, DataFrame], Any], DataFrame],
        depends_on: list[str] | None = None,
        step_type: str = "CUSTOM",
        metadata: dict[str, Any] | None = None,
    ) -> "PipelineGraph":
        """Register a custom graph node."""
        return self._register(name, func, depends_on or [], step_type, metadata or {})

    def transform_node(self, name: str, input_node: str, transformer: Transformer) -> "PipelineGraph":
        """Register a transformer node."""
        return self._register(
            name,
            lambda ctx, _spark, t=transformer, src=input_node: t.transform(ctx[src]),
            [input_node],
            "TRANSFORM",
            {"transformer": transformer.__class__.__name__},
        )

    def validate_node(self, name: str, input_node: str, validator: Validator) -> "PipelineGraph":
        """Register a validator node."""
        return self._register(
            name,
            lambda ctx, _spark, v=validator, src=input_node: v.validate(ctx[src]),
            [input_node],
            "VALIDATE",
            {"validator": validator.__class__.__name__},
        )

    def verify_node(self, name: str, input_node: str, verifier: Verifier) -> "PipelineGraph":
        """Register a verifier node."""
        return self._register(
            name,
            lambda ctx, _spark, v=verifier, src=input_node: v.verify(ctx[src]),
            [input_node],
            "VERIFY",
            {"verifier": verifier.__class__.__name__},
        )

    def join_node(
        self,
        name: str,
        left_node: str,
        right_node: str,
        on: str | list[str],
        how: str = "inner",
    ) -> "PipelineGraph":
        """Join two upstream nodes."""
        def join(ctx: dict[str, DataFrame], _spark: Any) -> DataFrame:
            return ctx[left_node].join(ctx[right_node], on=on, how=how)

        return self._register(name, join, [left_node, right_node], "JOIN", {"on": on, "how": how})

    def union_node(self, name: str, nodes: list[str], allow_missing_columns: bool = True) -> "PipelineGraph":
        """Union multiple upstream nodes."""
        if len(nodes) < 2:
            raise ValueError("union_node requires at least two input nodes")

        def union(ctx: dict[str, DataFrame], _spark: Any) -> DataFrame:
            head, *tail = [ctx[n] for n in nodes]
            result = head
            for df in tail:
                result = result.unionByName(df, allowMissingColumns=allow_missing_columns)
            return result

        return self._register(name, union, nodes, "UNION", {})

    def filter_node(self, name: str, input_node: str, condition: str | Callable[[DataFrame], DataFrame]) -> "PipelineGraph":
        """Filter an upstream node."""
        if callable(condition):
            func = lambda ctx, _spark, c=condition, src=input_node: c(ctx[src])
        else:
            func = lambda ctx, _spark, c=condition, src=input_node: ctx[src].filter(c)
        return self._register(name, func, [input_node], "FILTER", {})

    def to_target(self, node_name: str, target: dict[str, Any]) -> "PipelineGraph":
        """Set which node should be written."""
        self._target_node = node_name
        self._target = target
        return self

    def to_df(self, node_name: str | None = None) -> DataFrame:
        """Execute graph and return one node output."""
        self._validate_before_execute()
        ctx = self._execute_all()
        selected = node_name or self._target_node or next(reversed(ctx))
        return ctx[selected]

    def run(self) -> DataFrame:
        """Execute graph and write the configured target node."""
        self._validate_before_run()
        df = self.to_df(self._target_node)
        assert self._writer is not None and self._target is not None
        self._writer.write(df, self._target)
        return df

    def describe(self) -> str:
        """Return text topology."""
        return GraphDescriber.build_text(self._nodes, self._target_node)

    def describe_mermaid(self) -> str:
        """Return Mermaid topology."""
        return GraphDescriber.build_mermaid(self._nodes, self._target_node)

    def _execute_core(self) -> DataFrame:
        """Execute graph and return target or last node."""
        return self.to_df(self._target_node)

    def _execute_all(self) -> dict[str, DataFrame]:
        """Execute all graph nodes."""
        executor = GraphExecutor(self._spark, self._logger, self._deep_debug)
        if self._parallel:
            return executor.execute_parallel(self._nodes, self._max_workers)
        return executor.execute(self._nodes)

    def _validate_before_run(self) -> None:
        """Validate run settings."""
        self._validate_before_execute()
        if self._target_node is None:
            raise ValueError("Target node is required for run()")
        if self._target is None:
            raise ValueError("Target config is required for run()")
        if self._writer is None:
            raise ValueError("Writer is required for run()")

    def _validate_before_execute(self) -> None:
        """Validate execution settings."""
        if not self._nodes:
            raise ValueError("Graph is empty")

    def _register(
        self,
        name: str,
        func: Callable[[dict[str, DataFrame], Any], DataFrame],
        depends_on: list[str],
        step_type: str,
        metadata: dict[str, Any],
    ) -> "PipelineGraph":
        """Register a node with duplicate-name protection."""
        if name in self._nodes:
            raise ValueError(f"Duplicate graph node: {name}")
        self._nodes[name] = GraphNode(
            step=PipelineStep(name=name, step_type=step_type, func=func, metadata=metadata),
            depends_on=depends_on,
        )
        return self


class _InlineDataFrameReader(Reader):
    """Internal reader for graph `from_df` nodes."""

    def read(self, spark: Any, datasource: dict[str, Any]) -> DataFrame:
        """Return the DataFrame stored in the datasource."""
        return datasource["df"]

