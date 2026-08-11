# PipelineGraph — DAG-Based Workflow Engine

## When to Use What

| Scenario | Use |
|----------|-----|
| Simple A → B → C → write | `DataPipeline` (linear) |
| Branches, merges, diamond joins | `PipelineGraph` (DAG) |

```
DataPipeline (linear):    A → B → C → D → write

PipelineGraph (DAG):        ┌──→ B ──┐
                          A ┤        ├──→ D → write
                            └──→ C ──┘
```
![graph_in_action.png](media/graph_in_action.png)
---

## Quick Start

```python
from dagify.core.engine import PipelineGraph
from dagify.infrastructure.readers import DeltaReader
from dagify.infrastructure.writers import DeltaWriter

result = (
    PipelineGraph(spark)

    # 1. Read sources (root nodes — no dependencies)
    .read_source("customers", source=CUSTOMER_SOURCE, reader=DeltaReader())
    .read_source("orders",    source=ORDER_SOURCE,    reader=DeltaReader())

    # 2. Join them
    .join_node("joined", left_node="customers", right_node="orders",
               on="customer_id", how="inner")

    # 3. Transform
    .transform_node("enriched", input_node="joined", transformer=MyTransformer())

    # 4. Write
    .to_target("enriched", target=OUTPUT_TARGET)
    .write_with(DeltaWriter())
    .run()
)
```

---

## API Reference

### Constructor

```python
PipelineGraph(spark: SparkSession, deep_debug: bool = False)
```

| Parameter | Description |
|-----------|-------------|
| `spark` | Active SparkSession |
| `deep_debug` | `True` → logs row counts per node (expensive) |

### Source Nodes (Entry Points)

```python
# From a Reader + DataSource dict
.read_source(name, source, reader, select_columns=None)

# From an existing DataFrame
.from_df(name, df)
```

### Processing Nodes

Every node receives a **context dict** (`ctx`) containing all upstream DataFrames.

```python
# Generic: full control
.add_node(name, func=lambda ctx, spark: ..., depends_on=[...])

# Convenience wrappers (single upstream → single downstream)
.transform_node(name, input_node, transformer)   # Transformer ABC
.validate_node(name, input_node, validator)       # Validator ABC
.verify_node(name, input_node, verifier)          # Verifier ABC
.filter_node(name, input_node, condition)         # str or callable

# Join two upstream nodes
.join_node(name, left_node, right_node, on, how, select_columns=None)

# Union multiple upstream nodes
.union_node(name, nodes=["a", "b", ...], allow_missing_columns=True)
```

### Output

```python
.to_target(node_name, target)   # Which node to persist
.write_with(writer)             # How to persist (DeltaWriter, etc.)
.run()                          # Execute graph + write → returns ctx dict
.to_df(node_name)               # Execute graph → returns one DataFrame
.preview(node_name, rows=10)    # Execute graph → show() + returns DataFrame
```

### Introspection

```python
.describe()     # Print topology (node types + dependencies)
.node_names     # List of registered node names in insertion order
```

---

## Concepts

### Nodes and Dependencies

Each node has:
- A **unique name** (string)
- A **function** `(ctx: dict, spark: SparkSession) -> DataFrame`
- A **depends_on** list of upstream node names

The graph executor guarantees that all dependencies are executed before a node runs.

### Context Dict (`ctx`)

When a node's function executes, `ctx` contains the DataFrames of **all previously executed nodes**:

```python
.add_node(
    "user_orders",
    func=lambda ctx, spark: ctx["users"].join(ctx["orders"], "user_id"),
    depends_on=["users", "orders"]
)
# When this runs, ctx = {"users": <DataFrame>, "orders": <DataFrame>}
```

### Execution Order

Nodes execute in **topological order** (Kahn's algorithm). Ties break alphabetically for determinism. Each node executes **exactly once** — outputs are cached in `ctx`.

### Safety Checks (Before Execution)

| Check | Error |
|-------|-------|
| Duplicate node name | `ValueError` at registration time |
| Missing dependency | `ValueError`: "depends on undefined nodes" |
| Cycle detected | `ValueError`: "Cycle detected involving nodes" |
| Empty graph | `ValueError`: "Graph is empty" |
| Target without writer | `ValueError`: "no writer provided" |
| Writer without target | `ValueError`: "no target provided" |

---

## Examples

### Example 1: Diamond Join Pattern

```
  products ────────┐
                   ├──→ product_inventory ──┬──→ product_sales ──┐
  inventory ───────┘                        │                     │
                                            │                     ├──→ final → write
  sales ────────────────────────────────────┘                     │
                                                                  │
  returns ──→ product_returns ────────────────────────────────────┘
```

```python
from dagify.core.engine import PipelineGraph
from dagify.infrastructure.readers import DeltaReader
from dagify.infrastructure.writers import DeltaWriter

(
    PipelineGraph(spark)

    # Root nodes (no dependencies)
    .read_source("products",  source=PRODUCTS_SOURCE,  reader=DeltaReader())
    .read_source("inventory", source=INVENTORY_SOURCE, reader=DeltaReader())
    .read_source("sales",     source=SALES_SOURCE,     reader=DeltaReader())
    .read_source("returns",   source=RETURNS_SOURCE,   reader=DeltaReader())

    # product_inventory: join products + inventory
    .join_node("product_inventory", "products", "inventory",
               on="product_id", how="inner",
               select_columns=["product_id", "product_name", "stock_qty", "warehouse_id"])

    # product_sales: join sales + product_inventory
    .join_node("product_sales", "sales", "product_inventory",
               on="product_id", how="inner",
               select_columns=["product_id", "product_name", "sale_amount", "stock_qty"])

    # product_returns: join returns + product_inventory (reuses product_inventory!)
    .join_node("product_returns", "returns", "product_inventory",
               on="product_id", how="inner",
               select_columns=["product_id", "product_name", "return_qty", "stock_qty"])

    # final: union both
    .add_node("final",
              func=lambda ctx, spark:
                  ctx["product_sales"]
                  .unionByName(ctx["product_returns"], allowMissingColumns=True)
                  .distinct(),
              depends_on=["product_sales", "product_returns"])

    # Validate + write
    .validate_node("validated", "final", RequiredColumnsValidator(["product_id"]))
    .to_target("validated", target=OUTPUT_TARGET)
    .write_with(DeltaWriter())
    .run()
)
```

**Key point**: `product_inventory` is computed **once** and reused by both `product_sales` and `product_returns`.

---

### Example 2: Transform + Verify Chain

```python
(
    PipelineGraph(spark)
    .read_source("source", source=SOURCE_CONFIG, reader=DeltaReader(),
                 select_columns=["customer_id", "order_id", "country_code"])
    .transform_node("hashed", "source",
                    HashDiffColumnTransformer(["customer_id", "order_id"]))
    .transform_node("keyed", "hashed",
                    HashKeyColumnTransformer(["dim_id"], "primary_key"))
    .verify_node("verified", "keyed",
                 DataLossVerifier("output.dim_orders"))
    .to_target("verified", target=OUTPUT_TARGET)
    .write_with(DeltaWriter())
    .run()
)
```

---

### Example 3: Get DataFrame Without Writing (Testing)

```python
# Execute graph but don't write — useful for tests or debugging
df = (
    PipelineGraph(spark)
    .from_df("input", test_dataframe)
    .transform_node("result", "input", MyTransformer())
    .to_df("result")  # returns DataFrame, no write
)

assert "expected_column" in df.columns
```

---

### Example 4: Preview Before Committing

```python
(
    PipelineGraph(spark)
    .read_source("src", source=SOURCE, reader=DeltaReader())
    .transform_node("enriched", "src", MyTransformer())
    .preview("enriched", rows=20)  # prints 20 rows, returns DataFrame
)
```

---

### Example 5: Describe the Topology

```python
graph = (
    PipelineGraph(spark)
    .read_source("products", source=PRODUCTS_SRC, reader=DeltaReader())
    .read_source("orders", source=ORDERS_SRC, reader=DeltaReader())
    .join_node("joined", "products", "orders", on="product_id")
    .transform_node("enriched", "joined", MyTransformer())
    .to_target("enriched", target=TARGET)
    .write_with(DeltaWriter())
)

print(graph.describe())
```

Output:
```
PipelineGraph topology:

  READ       | products ← [(root)]
  READ       | orders ← [(root)]
  JOIN       | joined ← [products, orders]
  TRANSFORM  | enriched ← [joined]

  Target: enriched → output.enriched_orders
```

---

## How It Works Internally

```
1. Registration Phase (method calls)
   ┌─────────────────────────────────────┐
   │ .read_source() / .from_df()        │ → _GraphNode (step + deps=[])
   │ .add_node() / .join_node() / ...   │ → _GraphNode (step + deps=[...])
   │ .to_target() + .write_with()       │ → stored for final write
   └─────────────────────────────────────┘

2. Execution Phase (.run())
   ┌─────────────────────────────────────┐
   │ _GraphExecutor                      │
   │  ├─ _validate()     → cycle + dep  │
   │  ├─ _topological_sort() → order    │
   │  └─ for node in order:             │
   │       ctx[name] = node.func(ctx)   │
   └─────────────────────────────────────┘

3. Write Phase
   ┌─────────────────────────────────────┐
   │ writer.write(ctx[target_node])      │
   └─────────────────────────────────────┘
```

### Class Responsibilities (SRP)

| Class | Responsibility |
|-------|----------------|
| `PipelineGraph` | Fluent builder — registers nodes, holds config |
| `_GraphExecutor` | Validates DAG, computes order, executes nodes |
| `_GraphNode` | Data container: PipelineStep + dependency list |
| `PipelineStep` | Wraps function + metadata |
| `PipelineLogger` | Structured logging |

---

## Comparison: DataPipeline vs PipelineGraph

| Feature | DataPipeline | PipelineGraph |
|---------|-------------|---------------|
| Topology | Linear (A→B→C) | DAG (branches, merges) |
| Data flow | Single DataFrame passes through | Context dict with named DataFrames |
| Reuse intermediate | Not possible | Automatic (cached in ctx) |
| Method style | `.from_source().using().validate_with().run()` | `.read_source().join_node().transform_node().run()` |
| Node function signature | `(spark, df) -> df` | `(ctx, spark) -> df` |
| Existing components | ✅ Readers, Writers, Validators, Transformers, Verifiers | ✅ Same components |
| Cycle detection | N/A (linear) | ✅ Kahn's algorithm |
| Use when | Most pipelines | Complex joins, diamonds, multi-source merges |

---

## Testing

```bash
# Run all PipelineGraph tests
pytest tests/test_pipeline_graph.py -v

# Run all tests
pytest
```

## Examples

See `examples/notebook_linear_and_graph_example.py` for runnable examples covering all supported node types.

Test coverage includes:
- Node registration & duplicate detection
- All convenience nodes (transform, validate, verify, join, filter)
- Diamond DAG execution
- Cycle detection
- Missing dependency detection
- Empty graph, target/writer mismatch
- Writer integration
- Introspection (describe, node_names)
- Column projection in read_source

