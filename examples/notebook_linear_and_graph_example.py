# Databricks notebook source
"""Notebook-style examples for the sanitized modular pipeline framework.

This file is safe to publish. It uses generated sample data and generic names.
"""

# COMMAND ----------

from .componetns import (
    HashDiffTransformer,
    DataPipeline,
    DropNullsValidator,
    PipelineGraph,
    RequiredColumnsValidator,
    TargetTable,
)
from .infrastructure.readers import InMemoryReader
from .infrastructure.writers import MemoryWriter

# COMMAND ----------

customers_df = spark.createDataFrame(
    [
        ("C001", "Alice", "DE"),
        ("C002", "Bob", None),
        ("C003", "Charlie", "FR"),
    ],
    ["customer_id", "name", "country"],
)

orders_df = spark.createDataFrame(
    [
        ("C001", "O-100", 120.0),
        ("C001", "O-101", 80.0),
        ("C003", "O-102", 200.0),
    ],
    ["customer_id", "order_id", "amount"],
)

# COMMAND ----------
# Example 1: Linear pipeline

memory_writer = MemoryWriter()
target = TargetTable(name="clean_customers", location="memory.clean_customers").to_dict()

clean_customers = (
    DataPipeline(spark)
    .from_df("customers", customers_df)
    .using(InMemoryReader())
    .validate_with(RequiredColumnsValidator(["customer_id", "country"]))
    .validate_with(DropNullsValidator(["country"]))
    .transform_with(HashDiffTransformer(["customer_id", "country"]))
    .to_target(target)
    .write_with(memory_writer)
    .run()
)

clean_customers.show()

# COMMAND ----------
# Example 2: Graph pipeline with a join

customer_orders = (
    PipelineGraph(spark)
    .from_df("customers", clean_customers)
    .from_df("orders", orders_df)
    .join_node("customer_orders", "customers", "orders", on="customer_id", how="inner")
    .transform_node("hashed_orders", "customer_orders", AddHashDiffTransformer(["customer_id", "order_id"]))
    .to_df("hashed_orders")
)

customer_orders.show()

# COMMAND ----------
# Example 3: Inspect graph topology

graph = (
    PipelineGraph(spark)
    .from_df("customers", clean_customers)
    .from_df("orders", orders_df)
    .join_node("customer_orders", "customers", "orders", on="customer_id", how="inner")
    .transform_node("hashed_orders", "customer_orders", AddHashDiffTransformer(["customer_id", "order_id"]))
)

print(graph.describe())
print(graph.describe_mermaid())

