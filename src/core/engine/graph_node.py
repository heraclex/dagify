"""DAG node value object."""

from __future__ import annotations

from dataclasses import dataclass

from modular_pipeline.core.engine.pipeline_step import PipelineStep


@dataclass(frozen=True)
class GraphNode:
    """A pipeline step plus its upstream dependencies."""

    step: PipelineStep
    depends_on: list[str]

