"""Shared pytest fixtures."""

from __future__ import annotations

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Create one local Spark session for tests."""
    session = (
        SparkSession.builder.master("local[1]")
        .appName("dagify-pipeline-example-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()

