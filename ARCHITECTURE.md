# Dagify Architecture Documentation

![dagify_architecture.png](media/dagify_architecture.png)
## Table of Contents

1. [Overview](#overview)
2. [Design Principles](#design-principles)
3. [Directory Structure](#directory-structure)
4. [Core Components](#core-components)
5. [Medallion Architecture](#medallion-architecture)
6. [Data Flow](#data-flow)
7. [Design Patterns](#design-patterns)
8. [Metadata System](#metadata-system)
9. [Extension Points](#extension-points)

## Overview

Dagify is a modular, composable data pipeline framework for PySpark and Databricks. It provides a clean architecture for building linear ETL pipelines and complex DAG workflows while keeping code maintainable and testable.

### Problem Solved

**Traditional Approach:**
- All logic mixed in notebooks (hard to maintain and test)
- Difficult to understand business logic flow
- Hard to share components across pipelines
- No separation between orchestration and business logic
- Tight coupling to specific data formats

**Dagify Approach:**
- Clear separation of concerns across layers
- Reusable components across pipelines
- Testable, isolated business logic
- Notebooks focused on orchestration only
- Pluggable readers/writers for flexibility

## Design Principles

### 1. **Separation of Concerns**

The architecture clearly separates responsibilities:

```
┌─────────────────────────────────────────────────┐
│         Orchestration Layer (Notebooks)         │
│ - Pipeline setup and execution                  │
│ - Parameter management                          │
│ - Error handling & logging                      │
└─────────────────────────────────────────────────┘
                        ↓
┌─────────────────────────────────────────────────┐
│          Core Pipeline Framework                │
│ - DataPipeline fluent API                       │
│ - Interface definitions                         │
│ - Pipeline execution logic                      │
└─────────────────────────────────────────────────┘
                        ↓
┌──────────────────────┬──────────────────────────┐
│  Domain Logic Layer  │  Infrastructure Layer    │
├──────────────────────┼──────────────────────────┤
│ - Validators         │ - Readers (CSV, Delta,   │
│ - Transformers       │   Parquet, JSON, SQL,    │
│ - Verifiers          │   Rest API, In-Memory)   │
│ - Domain Constants   │ - Writers (Delta,        │
│ - Pipeline Configs   │   Parquet, CSV, SQL)     │
│                      │ - Factories              │
└──────────────────────┴──────────────────────────┘
```

**Responsibilities:**

- **Orchestration**: Notebook notebooks orchestrate pipeline execution, manage parameters, and handle errors
- **Core Framework**: Provides interfaces and pipeline orchestration logic
- **Domain Layer**: Contains business logic, validation rules, transformations specific to each product
- **Infrastructure Layer**: Handles I/O operations and data format specifics

### 2. **Designed Principles Applied**

#### Single Responsibility
Each class has ONE reason to change:

```python
# ✅ Good: Single responsibility
class CountryValidator(Validator):
    def validate(self, df: DataFrame) -> DataFrame:
        # Only validates country codes
        return df.filter(col("country_code").isin(self.allowed_countries))

class MarketingSilverTransformer(Transformer):
    def transform(self, df: DataFrame) -> DataFrame:
        # Only applies marketing-specific transformations
        return df.withColumn("marketing_segment", ...)

# ❌ Bad: Multiple responsibilities
class CountryValidatorAndTransformer:
    def process(self, df):
        # Validates AND transforms - too many reasons to change
        df = df.filter(...)  # Validation
        df = df.withColumn(...)  # Transformation
        return df
```

#### Open/Closed
Open for extension, closed for modification:

```python
# ✅ Good: Can extend without modifying existing code
class NewValidator(Validator):  # Extend Validator interface
    def validate(self, df: DataFrame) -> DataFrame:
        # New validation logic
        return df

# Usage: Just add to pipeline
.validate_with(NewValidator())

# ❌ Bad: Must modify existing validator class
# Modifying CountryValidator to add new logic
# Breaks existing code using CountryValidator
```

#### All implementations of an interface are interchangeable
```python
# All readers implement the Reader interface
readers: List[Reader] = [
    CSVReader(),      # Can substitute any
    DeltaReader(),    # reader for another
    ParquetReader(),  # without breaking code
    JSONReader(),
    SQLReader(),
    RestAPIReader(),
    InMemoryReader(),
]

# Pipeline works with any reader
for reader in readers:
    df = reader.read(spark, source)  # Uniform interface
```

#### Minimal, focused interfaces

```python
# ✅ Good: Focused interfaces
class Reader(ABC):
    @abstractmethod
    def read(self, spark, datasource) -> DataFrame: pass

class Validator(ABC):
    @abstractmethod
    def validate(self, df: DataFrame) -> DataFrame: pass

# ❌ Bad: Too many responsibilities in one interface
class DataProcessor(ABC):
    @abstractmethod
    def read(self) -> DataFrame: pass
    @abstractmethod
    def validate(self) -> DataFrame: pass
    @abstractmethod
    def transform(self) -> DataFrame: pass
    @abstractmethod
    def write(self) -> None: pass
```

#### Dependency Inversion
Depend on abstractions, not implementations:

```python
# ✅ Good: Pipeline depends on abstract Reader interface
class DataPipeline:
    def using(self, reader: Reader) -> "DataPipeline":  # Abstract type
        self._reader = reader
        return self

# ✅ Can inject any Reader implementation
pipeline.using(CSVReader())     # Concrete implementation
pipeline.using(DeltaReader())   # Another implementation

# ❌ Bad: Depends on concrete class
class DataPipeline:
    def __init__(self):
        self._reader = CSVReader()  # Hard-coded implementation
```

### 3. **Domain-Specific Language Design**

Method chaining creates readable, self-documenting pipelines:

```python
# ✅ Reads like a DSL (Domain-Specific Language)
(
    DataPipeline(spark)
    .from_source(silver_customer)  # Where does data come from?
    .using(DeltaReader())  # How to read it?
    .select_source_columns(required_columns)  # Which columns?
    .validate_with(CountryValidator())  # What rules to apply?
    .validate_with(GDPRValidator())  # More rules?
    .transform_with(HashDiffTransformer())  # What transformations?
    .join_with(purchasing_power, ...)  # Join with other data?
    .to_target(gold_customer_target)  # Where to write?
    .write_with(DeltaWriter())  # How to write?
    .run()  # Execute!
)

# Each method returns self, enabling method chaining
# Code reads top-to-bottom, following data flow
# Easy to understand pipeline at a glance
```

### 4. **Metadata-Driven Configuration**

Metadata YAML files define schema, rules, and properties:

```yaml
# sources/example_sources.yaml
dim_customer:
  schema: gold
  description: "Customer dimension table"
  columns:
    customer_id:
      type: "STRING"
      nullable: false
      description: "Unique customer identifier"
    first_name:
      type: "STRING"
      nullable: true
    country_code:
      type: "STRING"
      nullable: false
```

**Benefits:**
- Single source of truth for schema definitions
- Reusable across pipelines
- Easy to audit and validate
- Supports validation against schema
- Enables automatic table creation

## Directory Structure

```
dagify/
│
├── src/
│   │
│   ├── core/
│   │   ├── __init__.py
│   │   ├── interfaces.py           # Abstract base classes
│   │   │                           # - Reader, Writer, Validator, Transformer, Verifier
│   │   │
│   │   ├── engine/                 # Pipeline execution engine
│   │   │   ├── pipeline.py         # DataPipeline (Linear)
│   │   │   │                       # - Fluent API implementation
│   │   │   │                       # - Method chaining support
│   │   │   │
│   │   │   ├── pipeline_executor.py# Execution engine for pipeline steps
│   │   │   ├── pipeline_step.py    # Individual step with metadata tracking
│   │   │   │
│   │   │   └── pipeline_graph.py   # PipelineGraph (DAG)
│   │   │                           # - Complex DAG workflows
│   │   │                           # - Topological execution
│   │   │
│   │   ├── join_operation/         # Join operations for pipelines
│   │   │
│   │   └── data_rule.py            # Data Quality Rules
│   │                               # - Rule & RuleSet classes
│   │
│   ├── infrastructure/
│   │   │
│   │   ├── readers/
│   │   │   ├── __init__.py
│   │   │   ├── csv_reader.py       # Read from CSV files
│   │   │   ├── delta_reader.py     # Read from Delta tables
│   │   │   ├── json_reader.py      # Read from JSON files
│   │   │   ├── parquet_reader.py   # Read from Parquet files
│   │   │   ├── in_memory_reader.py # Read existing DataFrame (for from_df)
│   │   │   └── reader_factory.py   # Factory to create readers
│   │   │
│   │   └── writers/
│   │       ├── __init__.py
│   │       ├── csv_writer.py       # Write to CSV format
│   │       ├── delta_writer.py     # Write to Delta format
│   │       ├── parquet_writer.py   # Write to Parquet format
│   │       └── writer_factory.py   # Factory to create writers
│   │
│   ├── components/                 # Reusable pipeline components
│   │   │
│   │   ├── validators/             # Common validator implementations
│   │   │   ├── __init__.py
│   │   │   ├── required_columns_validator.py
│   │   │   ├── null_validator.py
│   │   │   └── region_validator.py
│   │   │
│   │   ├── transformers/           # Common transformer implementations
│   │   │   ├── __init__.py
│   │   │   ├── hash_diff_column_transformer.py
│   │   │   ├── hash_key_column_transformer.py
│   │   │   └── empty_column_value_transformer.py
│   │   │
│   │   └── verifiers/              # Post-pipeline quality checks
│   │       ├── __init__.py
│   │       ├── target_schema_verifier.py
│   │       └── data_loss_verifier.py
│   │
│   ├── sources/                    # Data source definitions
│   │   └── example_sources.yaml
│   │
│   └── utils/                      # Utility functions
│       └── logger.py               # PipelineLogger: structured logging
│
├── examples/
│   └── notebook_linear_and_graph_example.py
│
├── tests/
│   ├── __init__.py
│   ├── conftest.py                 # Test fixtures
│   ├── test_linear_pipeline.py
│   └── test_pipeline_graph.py
│
├── ARCHITECTURE.md                 # This file
├── DATA_PIPELINE_GRAPH.md          # DAG pipeline documentation
└── README.md                       # Quick start
```

## Core Components

### 1. DataPipeline Class

**Purpose**: Orchestrate data processing with a fluent, chainable API

**Key Responsibilities**:
- Method chaining for readable code
- Manage state (source, target, readers, writers, validators, transformers)
- Execute pipeline with proper error handling
- Support joins, filters, and custom transformations
- Support DataFrame input (from_df) and output (to_df, preview) - NEW V1.1
- Enable flexible execution order for complex workflows (DataPipeline V1.1)

**Architecture Pattern**: Fluent Builder + Strategy Pattern + Executor Pattern

**Constructor**:
```python
DataPipeline(spark: SparkSession, flexible_execution_order: bool = False)
```

**Key Methods**:
```python
class DataPipeline:
    def __init__(self, spark: SparkSession, flexible_execution_order: bool = False): ...
    
    # Data Source Methods
    def from_source(self, source: dict) -> "DataPipeline": ...        # From dict config
    def from_df(self, df: DataFrame) -> "DataPipeline": ...            # From DataFrame (NEW V1.1)
    
    # Reading & Column Selection
    def using(self, reader: Reader) -> "DataPipeline": ...
    def select_source_columns(self, columns: List[str]) -> "DataPipeline": ...
    def select_target_columns(self, columns: List[str]) -> "DataPipeline": ...  # (NEW V1.1)
    
    # Processing Operations
    def validate_with(self, validators) -> "DataPipeline": ...
    def transform_with(self, transformers) -> "DataPipeline": ...
    def verify_with(self, verifiers) -> "DataPipeline": ...
    def join_with(self, source, reader, on, how) -> "DataPipeline": ...
    def filter(self, condition) -> "DataPipeline": ...                 # (ENHANCED)
    def apply(self, transform_func: Callable) -> "DataPipeline": ...   # (ENHANCED)
    
    # Target & Execution
    def to_target(self, target: dict) -> "DataPipeline": ...
    def write_with(self, writer: Writer) -> "DataPipeline": ...
    
    # Output Methods (NEW V1.1)
    def preview(self, rows: int = 10) -> DataFrame: ...               
    def to_df(self) -> DataFrame: ...                                  
    def run(self) -> Optional[DataFrame]: ...
```

**Execution Flow**:
```
Linear Execution (V1):
  1. Read source data using specified reader (from_source or from_df)
  2. Apply select_source_columns filter if specified
  3. Apply all validators (throws if validation fails)
  4. Apply all joins
  5. Apply all transformers
  6. Apply all verifiers (throws if verification fails)
  7. Apply select_target_columns filter if specified
  8. Write to target using specified writer (if run() called)
  9. Return DataFrame (if to_df() called instead of run())

Flexible Execution (V1.1 Beta):
  - When flexible_execution_order=True, pipeline steps are registered in PipelineStep[] collection
  - Enables non-linear execution patterns (foundation for future DAG support)
  - Steps execute in the order they are registered by the executor
```

### 2. PipelineStep Class (NEW V1.1)

**Purpose**: Represent individual executable step with metadata tracking

**Key Attributes**:
- `func` - Transformation function (spark, df) -> df
- `name` - Human-readable step name for logging
- `type` - Step classification (READ, SELECT, VALIDATE, TRANSFORM, JOIN, VERIFY, FILTER, WRITE, CUSTOM)
- `metadata` - Additional tracking information (parameters, descriptions, etc)

**Key Methods**:
```python
class PipelineStep:
    def __init__(self, func: Callable, name: Optional[str] = None, 
                 type: str = "CUSTOM", metadata: Optional[dict] = None): ...
    def execute(self, spark, df) -> DataFrame: ...
```

**Benefits**:
- Enables pipeline step logging and debugging
- Foundation for flexible execution order (V1.1)
- Enables future DAG-based execution (V2)
- Metadata for observability and monitoring

### 3. PipelineExecutor Class (NEW V1.1)

**Purpose**: Execute pipeline steps in correct order with proper error handling

**Key Methods**:
```python
class PipelineExecutor:
    def __init__(self, spark: SparkSession, logger: PipelineLogger, deep_debug: bool = False): ...
    def execute(self, steps: List[PipelineStep]) -> DataFrame: ...
```

**Responsibilities**:
- Execute pipeline steps sequentially
- Handle step failures with proper error propagation
- Log step execution with timing and row counts
- Enable deep debug mode for troubleshooting


### 2. Reader Interface & Implementations

**Purpose**: Abstract different data formats (CSV, Delta, Parquet, JSON, SQL)

**Base Interface**:
```python
class Reader(ABC):
    @abstractmethod
    def read(self, spark: SparkSession, datasource: dict) -> DataFrame:
        pass
```

**Implementations**:

| Class | Format | Key Features |
|-------|--------|--------------|
| CSVReader | CSV Files | Handles headers, inferSchema option |
| DeltaReader | Delta Tables | Time travel support via version/timestamp |
| ParquetReader | Parquet Files | Schema inference, partition pruning |
| JSONReader | JSON Files | Multi-line JSON support |
| SQLReader | SQL Query | Direct query execution |
| RestAPIReader | REST APIs | Single/multi endpoint, headers/params/body, expected status checks, pagination |
| InMemoryReader | Spark DataFrame | Bridge existing DataFrames into DataPipeline |

**Factory Pattern**:
```python
# ReaderFactory creates appropriate reader by format
reader = ReaderFactory.create_reader(format_type="delta")
```

### 3. Writer Interface & Implementations

**Purpose**: Abstract different output formats

**Base Interface**:
```python
class Writer(ABC):
    @abstractmethod
    def write(self, df: DataFrame, target: dict) -> None:
        pass
```

**Implementations**:

| Class | Format | Key Features |
|-------|--------|--------------|
| DeltaWriter | Delta Tables | Transaction support, partition management |
| ParquetWriter | Parquet Files | Compression options, partitioning |
| CSVWriter | CSV Files | Header writing, quote handling |
| SQLWriter | SQL Table | Database inserts/updates |

### 4. Validator Interface & Implementations

**Purpose**: Data quality rules and business logic validation

**Base Interface**:
```python
class Validator(ABC):
    @abstractmethod
    def validate(self, df: DataFrame) -> DataFrame:
        """Validate and return DataFrame or raise exception"""
        pass
```

**Common Implementations**:

| Class | Purpose |
|-------|---------|
| CountryValidator | Validates country codes against allowed list |
| NullValidator | Checks for nulls in critical columns |
| RequiredColumnsValidator | Validates required columns exist |

**Custom Validator Example**:
```python
class AgeValidator(Validator):
    def validate(self, df: DataFrame) -> DataFrame:
        invalid_ages = df.filter((col("age") < 0) | (col("age") > 150))
        if invalid_ages.count() > 0:
            raise ValueError(f"Found {invalid_ages.count()} invalid ages")
        return df
```

### 5. Transformer Interface & Implementations

**Purpose**: Data transformations and enrichments

**Base Interface**:
```python
class Transformer(ABC):
    @abstractmethod
    def transform(self, df: DataFrame) -> DataFrame:
        pass
```

**Common Implementations**:

| Class | Purpose |
|-------|---------|
| HashDiffColumnTransformer | Add hash_diff for change data capture |
| EmptyColumnValueTransformer | Convert empty strings to nulls |

**Custom Transformer Example**:
```python
class SegmentationTransformer(Transformer):
    def transform(self, df: DataFrame) -> DataFrame:
        return df.withColumn(
            "customer_segment",
            when(col("annual_revenue") > 1000000, "Enterprise")
                .when(col("annual_revenue") > 100000, "Mid-Market")
                .otherwise("SMB")
        )
```

### 6. Verifier Interface & Implementations

**Purpose**: Post-pipeline data quality verification

**Base Interface**:
```python
class Verifier(ABC):
    @abstractmethod
    def verify(self, df: DataFrame) -> DataFrame:
        """Verify and return DataFrame or raise exception"""
        pass
```

**Common Implementations**:

| Class | Purpose |
|-------|---------|
| DataLossVerifier | Detect data loss vs previous load |
| TargetSchemaVerifier | Validate against metadata schema |
| DataLossCWiseVerifier | Country-wise data loss detection |

## Medallion Architecture

### Bronze (Raw)
- **Input**: Various formats (CSV, files, APIs, databases)
- **Processing**: Minimal validation, type conversion
- **Storage**: Row-based storage (Delta)
- **Example**: Raw customer files from source systems

### Silver (Cleaned & Conformed)
- **Input**: Bronze tables, external data
- **Processing**: Business rules, deduplication, standardization
- **Storage**: Delta tables with versioning
- **Example**: `silver.customers` with standardized columns

### Gold (Analytics-Ready)
- **Input**: Silver tables, reference data, dimensions
- **Processing**: Aggregations, enrichments, dimensional modeling
- **Storage**: Highly optimized Delta tables
- **Users**: Analysts, BI tools, ML models
- **Example**: `gold.dim_customer` with customer dimensions

## Data Flow

### Typical Data Pipeline Flow

```
Step 1: Read Source
┌─────────────────────────────────────────┐
│ Reader reads source based on format     │
│ (CSV, Delta, Parquet, JSON, SQL)        │
└──────────────────┬──────────────────────┘
                   ↓
Step 2: Validate
┌─────────────────────────────────────────┐
│ Multiple validators applied in sequence │
│ - Check required columns exist          │
│ - Validate business rules               │
│ - Check data quality thresholds         │
│ Throws exception on first failure       │
└──────────────────┬──────────────────────┘
                   ↓
Step 3: Join (Optional)
┌─────────────────────────────────────────┐
│ Join with reference/dimension data      │
│ Different readers can be used           │
│ (e.g., read Delta while main is CSV)    │
└──────────────────┬──────────────────────┘
                   ↓
Step 4: Transform
┌─────────────────────────────────────────┐
│ Multiple transformers applied           │
│ - Add calculated columns                │
│ - Standardize values                    │
│ - Apply business logic                  │
└──────────────────┬──────────────────────┘
                   ↓
Step 5: Verify
┌─────────────────────────────────────────┐
│ Post-pipeline verification              │
│ - Check data loss vs previous load      │
│ - Validate schema against metadata      │
│ - Custom quality checks                 │
└──────────────────┬──────────────────────┘
                   ↓
Step 6: Write
┌─────────────────────────────────────────┐
│ Writer writes to target based on format │
│ (Delta, Parquet, CSV, SQL)              │
│ Options: overwrite, append, ignore      │
└─────────────────────────────────────────┘
```

## Design Patterns

### 1. Builder Pattern

Creates complex objects step-by-step with readable, chainable syntax:

```python
# Define pipeline step-by-step
pipeline = (
    DataPipeline(spark)
        .from_source(source)
        .using(reader)
        .validate_with(validators)
        .transform_with(transformers)
        .to_target(target)
        .write_with(writer)
)

# Execute when ready
pipeline.run()
```

**Benefits**:
- Self-documenting code
- Easy to modify step order
- Clear data flow visualization
- Type-safe with IDE support

### 2. Strategy Pattern

Different implementations of an interface are interchangeable:

```python
# Different strategies for reading
strategies = [CSVReader(), DeltaReader(), ParquetReader(), RestAPIReader(), InMemoryReader()]

# Pipeline works with any strategy
for strategy in strategies:
    df = strategy.read(spark, source)
```

**Benefits**:
- Extensible without modifying existing code
- Easy to mock for testing
- Supports runtime strategy selection

### 3. Factory Pattern

Centralized creation of objects:

```python
# ReaderFactory creates appropriate reader
reader = ReaderFactory.create_reader("delta")  # Returns DeltaReader()
writer = WriterFactory.create_writer("csv")    # Returns CSVWriter()

# Makes it easy to add new formats
# Register new reader/writer once, used everywhere
```

**Benefits**:
- Centralized creation logic
- Easy to add new formats
- Single place to change creation logic

### 4. Singleton Pattern

Ensures single instance across application:

```python
# MetadataConfigSingleton returns same instance
config1 = MetadataConfigSingleton.get_instance("marketing", "gold")
config2 = MetadataConfigSingleton.get_instance("marketing", "gold")

assert config1 is config2  # True - same instance

# Avoids reloading YAML files multiple times
```

**Benefits**:
- Shared state across pipeline
- Performance optimization (load metadata once)
- Thread-safe instance management

### 5. Decorator Pattern

Add behavior to objects without modifying original:

```python
# Validators "decorate" data with validation behavior
df = validator1.validate(df)  # Check rules
df = validator2.validate(df)  # Check more rules

# Transformers "decorate" data with new columns/changes
df = transformer1.transform(df)  # Add hash_diff
df = transformer2.transform(df)  # Add segments
```

**Benefits**:
- Composable behavior
- Each validator/transformer has single responsibility
- Easy to reorder or disable validators

### 6. Template Method Pattern

Abstract class defines algorithm structure, subclasses fill in details:

```python
class Reader(ABC):
    @abstractmethod
    def read(self, spark, datasource) -> DataFrame:
        """Subclasses implement this method"""
        pass

class CSVReader(Reader):
    def read(self, spark, datasource):
        # Specific implementation for CSV
        return spark.read.format("csv").load(datasource["path"])
```

**Benefits**:
- Consistent interface for all readers
- Subclasses focus on specific format logic
- Easy to verify all readers work correctly

## Metadata System

### YAML Metadata Files

Located in `sources/`:

```yaml
# File: sources/example_sources.yaml
dim_customer:
  schema: "gold"
  description: "Customer dimension table"
  columns:
    customer_id:
      type: "STRING"
      nullable: false
      description: "Unique customer identifier"
    first_name:
      type: "STRING"
      nullable: true
      description: "Customer first name"
    country_code:
      type: "STRING"
      nullable: false
      description: "ISO 3166-1 alpha-2 country code"
```

### YAMLMetadataConfig Class

Loads and provides access to metadata:

```python
config = YAMLMetadataConfig("example_sources")

# Get data source
source = config.get_datasource("dim_customer", layer="gold")

# Get target table
target = config.get_target_table("dim_customer", layer="gold")

# Get columns
columns = config.get_columns("dim_customer")

# Get all table names
tables = config.get_all_tables()
```

### MetadataConfigSingleton Class

Singleton pattern for caching metadata:

```python
# Get instance (loads YAML only once)
config = MetadataConfigSingleton.get_instance("example", "gold")

# Configure mapping in singleton
yaml_file_mapping = {
    "example_gold": "example_sources",
    "example_silver": "silver_sources",
    # ... more mappings
}
```

### TableCreator Class

Generates DDL statements from metadata:

```python
creator = TableCreator(spark, config)

# Generate and execute CREATE TABLE
creator.create_table(schema="gold", table_name="dim_customer")

# Generate and execute ALTER TABLE for schema changes
creator.check_and_alter_table(schema="gold", table_name="dim_customer")

# Get SQL without executing
sql = creator.construct_table_creation_sql("gold", "dim_customer")
```

**Generated SQL Example**:

```sql
CREATE TABLE IF NOT EXISTS gold.dim_customer (
    customer_id STRING NOT NULL COMMENT 'Unique customer identifier',
    first_name STRING COMMENT 'First name',
    country_code STRING NOT NULL COMMENT 'Country code'
)
USING DELTA
COMMENT 'Customer dimension table'
TBLPROPERTIES (
  delta.logRetentionDuration = '7 days',
  delta.deletedFileRetentionDuration = '7 days'
)
```

## PipelineGraph (DAG Workflows)

**Purpose**: Support complex DAG (Directed Acyclic Graph) workflows beyond linear pipelines

**Design**: 
```
DAG design support for complex cases
  ┌──→ B ──┐
A ┤        ├──→ D → final → writer
  └──→ C  ─┘
```

**API**:
```python
from dagify.core.engine import PipelineGraph

graph = PipelineGraph(spark)
graph.read_source("customers", source=CUSTOMER_SOURCE, reader=DeltaReader())
graph.read_source("orders", source=ORDER_SOURCE, reader=DeltaReader())
graph.join_node("joined", "customers", "orders", on="customer_id")
graph.to_target("joined", target_config)
graph.write_with(DeltaWriter())
result = graph.run()
```

See [DATA_PIPELINE_GRAPH.md](DATA_PIPELINE_GRAPH.md) for full documentation.

### Rule & RuleSet Classes (Data Quality)

**Purpose**: Define declarative data quality rules

**Usage**:
```python
from dagify.core.data_rule import Rule, RuleSet
from pyspark.sql.functions import col

# Define individual rules
rule1 = Rule(
    name="non_null_customer_id",
    condition=col("customer_id").isNotNull(),
    cause="customer_id is required for all records",
    severity="ERROR"
)

rule2 = Rule(
    name="valid_email_format",
    condition=col("email").like("%@%"),
    cause="email must contain @ symbol",
    severity="WARNING",
    enabled=True
)

# Combine into RuleSet
ruleset = RuleSet([rule1, rule2])
active_rules = ruleset.get_active_rules()  # Only enabled rules
```

**Benefits**:
- Declarative rule definitions
- Easy to enable/disable rules
- Severity levels for different rule types
- Foundation for future data quality framework

## Extension Points

### Adding a New Data Format Reader

```python
# 1. Create new reader class
from dagify.core.interfaces import Reader

class AvroReader(Reader):
    def read(self, spark, datasource: dict) -> DataFrame:
        return spark.read.format("avro").load(datasource["path"])

# 2. Register in ReaderFactory
ReaderFactory.register("avro", AvroReader)

# 3. Use in pipeline
df = DataPipeline(spark)\
    .from_source(source)\
    .using(AvroReader())\
    .run()
```

### Adding a New Data Format Writer

```python
# 1. Create new writer class
from dagify.core.interfaces import Writer

class AvroWriter(Writer):
    def write(self, df: DataFrame, target: dict) -> None:
        df.write.format("avro")\
            .mode(target.get("mode", "overwrite"))\
            .save(target["path"])

# 2. Register in WriterFactory
WriterFactory.register("avro", AvroWriter)

# 3. Use in pipeline
DataPipeline(spark)\
    .from_source(source)\
    .using(DeltaReader())\
    .to_target(target)\
    .write_with(AvroWriter())\
    .run()
```

### Adding Custom Validators

```python
# Create custom validator
from dagify.core.interfaces import Validator

class EmailValidator(Validator):
    def validate(self, df: DataFrame) -> DataFrame:
        # Check required fields
        required_columns = ["customer_id", "email", "country_code"]
        for col_name in required_columns:
            if col_name not in df.columns:
                raise ValueError(f"Missing required column: {col_name}")
        
        # Check business rules
        invalid_emails = df.filter(~col("email").like("%@%"))
        if invalid_emails.count() > 0:
            raise ValueError(f"Found {invalid_emails.count()} invalid emails")
        
        return df
```

### Adding Domain-Specific Transformers

```python
# Create in src/domains/{product}/{layer}/transformer.py
from Databricks.data_products.src.core.interfaces import Transformer

class MarketingSilverTransformer(Transformer):
    def transform(self, df: DataFrame) -> DataFrame:
        # Add marketing-specific columns
        df = df.withColumn(
            "email_domain",
            lower(regexp_extract(col("email"), "@(.+)$", 1))
        )
        
        # Standardize name fields
        df = df.withColumn("first_name", initcap(col("first_name")))
        df = df.withColumn("last_name", initcap(col("last_name")))
        
        return df
```

## Best Practices

1. **Single Responsibility**: Each validator/transformer handles one concern
2. **Reusability**: Put common logic in shared components
3. **Testing**: Write unit tests for validators and transformers
4. **Documentation**: Add docstrings explaining business logic
5. **Configuration**: Use source config for each pipeline
6. **Metadata**: Use YAML for schema definitions and validation
7. **Error Handling**: Validators should raise clear exceptions
8. **Logging**: Use PipelineLogger for observability

## Related Documentation

- **README.md** — Quick start guide and feature overview
- **DATA_PIPELINE_GRAPH.md** — DAG-based workflow engine documentation

