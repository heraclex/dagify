"""Tests for the DAG PipelineGraph."""

from __future__ import annotations

import pytest

from modular_pipeline.core import AddHashDiffTransformer, PipelineGraph


def test_pipeline_graph_joins_and_transforms(spark):
    """Graph pipeline joins two in-memory sources and hashes output rows."""
    customers = spark.createDataFrame(
        [("C001", "Alice"), ("C002", "Bob")],
        ["customer_id", "name"],
    )
    orders = spark.createDataFrame(
        [("C001", "O-1"), ("C001", "O-2")],
        ["customer_id", "order_id"],
    )

    result = (
        PipelineGraph(spark)
        .from_df("customers", customers)
        .from_df("orders", orders)
        .join_node("joined", "customers", "orders", on="customer_id")
        .transform_node("hashed", "joined", AddHashDiffTransformer(["customer_id", "order_id"]))
        .to_df("hashed")
    )

    assert result.count() == 2
    assert "hash_diff" in result.columns


def test_pipeline_graph_rejects_duplicate_node_names(spark):
    """Duplicate node names fail during graph registration."""
    df = spark.createDataFrame([("C001",)], ["customer_id"])

    graph = PipelineGraph(spark).from_df("customers", df)

    with pytest.raises(ValueError, match="Duplicate graph node"):
        graph.from_df("customers", df)


def test_pipeline_graph_rejects_missing_dependency(spark):
    """Missing dependencies fail before execution."""
    graph = PipelineGraph(spark).add_node(
        "bad_node",
        func=lambda ctx, spark: ctx["missing"],
        depends_on=["missing"],
    )

    with pytest.raises(ValueError, match="undefined"):
        graph.to_df("bad_node")

