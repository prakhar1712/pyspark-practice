# PySpark Practice

A hands-on path from Spark fundamentals to production-grade data engineering. Each module will pair concise notes with runnable examples, exercises, and small projects.

## Start here

1. Open [notebooks/01_create_spark_session.ipynb](notebooks/01_create_spark_session.ipynb) to start a local Spark session and build your first DataFrame.
2. Run it in Jupyter, VS Code, or Google Colab. The notebook installs PySpark with `%pip install pyspark`; a Java runtime is also needed for local Spark.
3. Try the [guided retail orders exercise](notebooks/02_guided_retail_orders_exercise.ipynb). It explains why PySpark is used, walks through data quality and analytics tasks, and gives staged hints.
4. The notebook includes runnable worked-solution cells after the tasks, expected results, and a folded detailed walkthrough. Try the exercise first, then compare your work.
5. Continue with [the advanced PySpark exercise](notebooks/03_advanced_performance_and_streaming.ipynb) for skew, salting, broadcast joins, partition tuning, caching, AQE, analytical window functions, RDDs, and event-time streaming. It includes hints and runnable worked solutions.

## Learning roadmap

### 1. Python and distributed-data foundations
- Python collections, functions, lambdas, iterators, exceptions, and virtual environments
- Relational tables, schemas, data types, nulls, and basic SQL
- Why distributed computing is useful; parallelism, partitioning, and data locality
- Spark overview: driver, executors, cluster manager, application, job, stage, task, and DAG
- Spark's lazy evaluation model and fault tolerance

### 2. Environment and Spark sessions
- Installing PySpark and setting up Java
- Local mode versus a cluster
- Creating and stopping a `SparkSession`
- Application names, session reuse, SQL configuration, and runtime configuration
- Spark UI basics and reading application logs

### 3. DataFrame essentials
- Creating DataFrames from Python objects, files, and RDDs
- `Row`, inferred schemas, explicit `StructType` / `StructField` schemas
- Inspecting data with `show`, `printSchema`, `columns`, and `dtypes`
- Selecting, aliasing, renaming, adding, and dropping columns
- Filtering, sorting, limiting, distinct values, and removing duplicates
- Actions versus transformations; narrow versus wide transformations

### 4. Columns, expressions, and built-in functions
- Column expressions and the `pyspark.sql.functions` API
- Comparison, Boolean, arithmetic, conditional, and null-safe expressions
- String, regular-expression, date, timestamp, and numeric functions
- Casting types, parsing values, and handling malformed input
- Null handling with `isNull`, `coalesce`, `fillna`, and `dropna`
- Avoiding Python loops when a Spark expression can do the work

### 5. Aggregations and relational operations
- `groupBy`, aggregate functions, aliases, and multi-level summaries
- Windows: partitioning, ordering, frames, ranking, lag/lead, and running totals
- Inner, left, right, full, semi, and anti joins
- Join keys, duplicate columns, null keys, and join validation
- Unions, set operations, and combining differently shaped data
- Nested data: structs, arrays, maps, explode, and higher-order functions

### 6. Spark SQL and catalogs
- Temporary views and SQL queries over DataFrames
- CTEs, subqueries, joins, aggregations, and window SQL
- Databases, tables, catalogs, and managed versus external tables
- SQL functions and interoperability between DataFrame API and SQL
- Reading logical and physical plans with `explain`

### 7. Reading and writing data
- CSV, JSON, Parquet, and ORC; Avro where available
- Reader and writer options, schemas, and corrupt-record handling
- Compression, partitioned folders, and partition pruning
- Append, overwrite, error-if-exists, and ignore save modes
- File sizing, small-file problems, and schema evolution
- Intro to table formats such as Delta Lake or Iceberg as optional extensions

### 8. RDDs and lower-level APIs
- RDDs, transformations, actions, and key-value operations
- When the DataFrame API is preferable and when RDDs are useful
- Serialization, closures, accumulators, and broadcast variables
- Interoperability between RDDs and DataFrames

### 9. User-defined functions
- Why native Spark SQL functions are usually the first choice
- Regular Python UDFs and their serialization/runtime costs
- Pandas UDFs, Arrow, and vectorized processing
- Type hints, return schemas, null behavior, and testing UDFs

### 10. Performance and Spark internals
- Jobs, stages, tasks, DAG scheduling, and the Catalyst optimizer
- Reading physical plans and Spark UI execution details
- Partitions, `repartition`, `coalesce`, and partition sizing
- Shuffles, data skew, salting, and skew-aware joins
- Broadcast joins, join strategies, and adaptive query execution
- Caching and persistence levels; when caching hurts
- Executor memory, garbage collection, parallelism, and common bottlenecks
- Predicate pushdown, column pruning, and efficient file formats
- Benchmarking changes and avoiding premature tuning

### 11. Structured Streaming
- Streaming DataFrames and micro-batch processing
- Sources and sinks; file streams and Kafka as an optional integration
- Event time, processing time, windows, and watermarks
- Stateful aggregations, late data, and output modes
- Checkpointing, recovery, delivery guarantees, and idempotent writes
- Monitoring and debugging a streaming query

### 12. Testing and production practices
- Unit testing transformations with small deterministic DataFrames
- Schema and data-quality checks; reusable validation rules
- Local development, packaging, dependency management, and configuration
- Submitting jobs with `spark-submit`; cluster deployment concepts
- Logging, metrics, Spark UI, and operational monitoring
- Secrets handling, access control, and safe handling of sensitive data
- Idempotency, retries, checkpoints, and reproducible pipelines
- Spark and Python version compatibility

### 13. Advanced and ecosystem topics
- Spark Connect and client/server workflows
- Pandas API on Spark
- Arrow interoperability and performance trade-offs
- MLlib: feature preparation, pipelines, estimators, and evaluation
- Graph processing with GraphFrames as an optional extension
- Table formats, catalogs, orchestration, and lakehouse design
- Cost-aware design, resource sizing, and production architecture

## Suggested projects

1. **CSV cleanup:** ingest messy files, define schemas, clean nulls and invalid values, and write Parquet.
2. **Retail analytics:** join orders, customers, and products; compute business metrics and window-based rankings.
3. **Skewed data investigation:** inspect a slow join, identify skew, and compare a tuned plan.
4. **Streaming metrics:** aggregate event-time data with watermarks and recover from a checkpoint.
5. **End-to-end pipeline:** make a tested, configurable batch pipeline with quality checks and clear logging.

## Progress tracker

- [ ] 01 — Create a Spark session and first DataFrame
- [ ] 02 — Schemas, columns, and built-in functions
- [ ] 03 — Aggregations and window functions
- [ ] 04 — Joins and nested data
- [ ] 05 — Spark SQL and query plans
- [ ] 06 — File formats and data pipelines
- [ ] 07 — RDDs and user-defined functions
- [ ] 08 — Performance tuning
- [ ] 09 — Structured Streaming
- [ ] 10 — Testing, deployment, and capstone

## Working principles

- Prefer DataFrames and built-in Spark expressions for structured data.
- Declare schemas for repeatable pipelines instead of relying on inference.
- Inspect plans and measurements before tuning.
- Keep examples small locally, but reason about partitions and shuffles as if the data were large.
- Record the Spark/Python versions used by each notebook when examples depend on version-specific behavior.
