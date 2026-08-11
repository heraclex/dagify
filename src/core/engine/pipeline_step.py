"""Pipeline step value object."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable

from pyspark.sql import DataFrame


@dataclass(frozen=True)
class PipelineStep:
    """A single named operation in a linear or graph pipeline."""

    name: str
    step_type: str
    func: Callable[..., DataFrame]
    metadata: dict[str, Any] = field(default_factory=dict)

