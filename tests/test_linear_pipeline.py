"""Tests for the linear DataPipeline."""

from __future__ import annotations

import pytest

from modular_pipeline.core import AddHashDiffTransformer, DataPipeline, DropNullsValidator, RequiredColumnsValidator
from modular_pipeline.infrastructure.readers import InMemoryReader
from modular_pipeline.infrastructure.writers import MemoryWriter


def test_linear_pipeline_validates_transforms_and_writes(spark):
    """Linear pipeline filters nulls, adds hash, and writes via memory writer."""
    df = spark.createDataFrame(
        [("C001", "DE"), ("C002", None)],
        ["customer_id", "country"],
    )
    writer = MemoryWriter()

    result = (
        DataPipeline(spark)
        .from_df("customers", df)
        .using(InMemoryReader())
        .validate_with(RequiredColumnsValidator(["customer_id", "country"]))
        .validate_with(DropNullsValidator(["country"]))
        .transform_with(AddHashDiffTransformer(["customer_id", "country"]))
        .to_target({"name": "memory_target"})
        .write_with(writer)
        .run()
    )

    assert result.count() == 1
    assert "hash_diff" in result.columns
    assert writer.last_df is result


def test_required_columns_validator_raises_for_missing_column(spark):
    """Missing columns fail fast."""
    df = spark.createDataFrame([("C001",)], ["customer_id"])

    pipeline = (
        DataPipeline(spark)
        .from_df("customers", df)
        .using(InMemoryReader())
        .validate_with(RequiredColumnsValidator(["customer_id", "country"]))
    )

    with pytest.raises(ValueError, match="Missing required"):
        pipeline.to_df()

