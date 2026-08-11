# Dagify

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](https://www.python.org/downloads/)
[![PySpark](https://img.shields.io/badge/PySpark-3.5+-orange.svg)](https://spark.apache.org/docs/latest/api/python/)

A modular, testable pipeline framework for Databricks and PySpark. Build linear ETL pipelines or complex DAG workflows with composable, reusable components.

## ✨ Features

- **Linear Pipelines** — Simple ETL with `DataPipeline` for sequential transformations
- **DAG Pipelines** — Branching and merging workflows with `PipelineGraph`
- **Composable Components** — Plug-and-play validators, transformers, and verifiers
- **Environment-Aware** — YAML-backed source registry with environment resolution
- **Testable** — Designed for unit testing with local PySpark DataFrames
- **Thin Notebooks** — Keep notebooks clean; move logic to testable Python classes

## 📦 Installation

```bash
pip install dagify-example
```

Or install from source:

```bash
git clone https://github.com/heraclex/dagify.git
cd dagify
pip install -e ".[dev]"
```

## 🚀 Quick Start

### Linear Pipeline

```python
from modular_pipeline.core import DataPipeline
from modular_pipeline.infrastructure.readers import InMemoryReader
from modular_pipeline.infrastructure.writers import MemoryWriter
from modular_pipeline.core.components import RequiredColumnsValidator, AddHashDiffTransformer

target = {"name": "demo_output"}

result = (
    DataPipeline(spark)
    .from_df("input", input_df)
    .using(InMemoryReader())
    .validate_with(RequiredColumnsValidator(["customer_id", "country"]))
    .transform_with(AddHashDiffTransformer(["customer_id", "country"]))
    .to_target(target)
    .write_with(MemoryWriter())
    .run()
)
```

### Graph Pipeline (DAG)

```python
from modular_pipeline.core import PipelineGraph

result = (
    PipelineGraph(spark)
    .from_df("customers", customers_df)
    .from_df("orders", orders_df)
    .join_node("joined", "customers", "orders", on="customer_id")
    .to_df("joined")
)
```

## 📁 Project Structure

```text
dagify/
├── pyproject.toml
├── src/
│   ├── components/      # Reusable validators, transformers, verifiers
│   ├── core/            # Pipeline interfaces, linear & DAG engines
│   │   └── join_operation/  # Join operations for pipelines
│   ├── infrastructure/  # Readers, writers, factories
│   ├── sources/         # YAML-backed source registry
│   └── utils/           # Lightweight logging utilities
├── examples/
│   └── notebook_linear_and_graph_example.py
└── tests/
    ├── conftest.py
    ├── test_linear_pipeline.py
    └── test_pipeline_graph.py
```

## 🧪 Running Tests

```bash
pip install -e ".[dev]"
pytest
```

## 🏗️ Architecture

Dagify promotes a contract-based architecture with these core abstractions:

| Component | Purpose |
|-----------|---------|
| `Reader` | Load data from various sources |
| `Validator` | Validate data quality and schema |
| `Transformer` | Apply business logic transformations |
| `Verifier` | Verify output data integrity |
| `Writer` | Write data to target destinations |

Compose these components into pipelines:
- **`DataPipeline`** — Linear ETL: read → validate → transform → verify → write
- **`PipelineGraph`** — DAG workflows with branching, merging, and parallel execution

## 🤝 Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

1. Fork the repository
2. Create your feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add some amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 👤 Author

**Toan Le** — [@heraclex](https://github.com/heraclex)

---

⭐ If you find this project useful, please consider giving it a star!

