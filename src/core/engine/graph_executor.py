"""DAG validation and execution."""

from __future__ import annotations

from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any

from pyspark.sql import DataFrame

from modular_pipeline.core.engine.graph_node import GraphNode
from modular_pipeline.utils.pipeline_logger import PipelineLogger


class GraphExecutor:
    """Validate, topologically sort, and execute a DAG of DataFrame nodes."""

    def __init__(self, spark: Any, logger: PipelineLogger, deep_debug: bool = False) -> None:
        """Initialize executor."""
        self.spark = spark
        self.logger = logger
        self.deep_debug = deep_debug

    def execute(self, nodes: dict[str, GraphNode]) -> dict[str, DataFrame]:
        """Execute all nodes in deterministic topological order."""
        self._validate(nodes)
        ctx: dict[str, DataFrame] = {}
        for name in self._topological_sort(nodes):
            ctx[name] = self._execute_one(name, nodes[name], ctx)
        return ctx

    def execute_parallel(self, nodes: dict[str, GraphNode], max_workers: int | None = None) -> dict[str, DataFrame]:
        """Execute independent nodes in the same topological level concurrently."""
        self._validate(nodes)
        ctx: dict[str, DataFrame] = {}
        for level in self._level_order(nodes):
            if len(level) == 1:
                name = level[0]
                ctx[name] = self._execute_one(name, nodes[name], ctx)
                continue
            with ThreadPoolExecutor(max_workers=max_workers or len(level)) as pool:
                futures = {pool.submit(self._execute_one, name, nodes[name], ctx): name for name in level}
                for future in as_completed(futures):
                    ctx[futures[future]] = future.result()
        return ctx

    def _execute_one(self, name: str, node: GraphNode, ctx: dict[str, DataFrame]) -> DataFrame:
        """Execute one graph node."""
        self.logger.info(f"Executing node {name} depends_on={node.depends_on}")
        return node.step.func(ctx, self.spark)

    @staticmethod
    def _validate(nodes: dict[str, GraphNode]) -> None:
        """Validate missing dependencies and cycles."""
        names = set(nodes)
        for name, node in nodes.items():
            missing = sorted(set(node.depends_on) - names)
            if missing:
                raise ValueError(f"Node '{name}' depends on undefined node(s): {missing}")
        order = GraphExecutor._topological_sort(nodes)
        if len(order) != len(nodes):
            raise ValueError("Cycle detected in graph")

    @staticmethod
    def _topological_sort(nodes: dict[str, GraphNode]) -> list[str]:
        """Return deterministic topological order."""
        in_degree = {name: len(node.depends_on) for name, node in nodes.items()}
        queue = sorted(name for name, degree in in_degree.items() if degree == 0)
        order: list[str] = []
        while queue:
            current = queue.pop(0)
            order.append(current)
            for name in sorted(nodes):
                if current in nodes[name].depends_on:
                    in_degree[name] -= 1
                    if in_degree[name] == 0:
                        queue.append(name)
                        queue.sort()
        return order

    @staticmethod
    def _level_order(nodes: dict[str, GraphNode]) -> list[list[str]]:
        """Group nodes by dependency level for parallel execution."""
        in_degree = {name: len(node.depends_on) for name, node in nodes.items()}
        current = sorted(name for name, degree in in_degree.items() if degree == 0)
        levels: list[list[str]] = []
        while current:
            levels.append(current)
            next_level: list[str] = []
            for item in current:
                for name in sorted(nodes):
                    if item in nodes[name].depends_on:
                        in_degree[name] -= 1
                        if in_degree[name] == 0:
                            next_level.append(name)
            current = sorted(next_level)
        return levels

