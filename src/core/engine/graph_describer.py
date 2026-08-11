"""Text and Mermaid descriptions for DAG pipelines."""

from __future__ import annotations

from modular_pipeline.core.engine.graph_node import GraphNode


class GraphDescriber:
    """Build human-readable descriptions for graph pipelines."""

    @staticmethod
    def build_text(nodes: dict[str, GraphNode], target_node: str | None = None) -> str:
        """Return a compact text topology."""
        lines = ["PipelineGraph topology:", ""]
        for name, node in nodes.items():
            deps = ", ".join(node.depends_on) if node.depends_on else "(root)"
            lines.append(f"  {node.step.step_type:10s} | {name} <- [{deps}]")
        if target_node:
            lines.append("")
            lines.append(f"  Target node: {target_node}")
        return "\n".join(lines)

    @staticmethod
    def build_mermaid(nodes: dict[str, GraphNode], target_node: str | None = None) -> str:
        """Return a Mermaid graph definition."""
        ids = {name: f"N{idx}" for idx, name in enumerate(nodes)}
        lines = ["graph TD"]
        for name, node in nodes.items():
            lines.append(f'    {ids[name]}["{node.step.step_type}<br/>{name}"]')
            for dep in node.depends_on:
                lines.append(f"    {ids[dep]} --> {ids[name]}")
        if target_node and target_node in ids:
            lines.append("    classDef target fill:#e8f5e9,stroke:#2e7d32,stroke-width:2px")
            lines.append(f"    class {ids[target_node]} target")
        return "\n".join(lines)

