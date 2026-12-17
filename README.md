6. Explore UDFs, nested data, SQL, MLlib, Pandas API on Spark, Spark Connect, and Kafka in the [ecosystem APIs exercise](notebooks/06_pyspark_ecosystem_apis_mllib_connect_kafka.ipynb). Optional integrations explain their setup requirements.
7. Practice JDBC and cloud data sources, checkpoint recovery, Spark History Server, and cluster security in the [data sources and production reliability exercise](notebooks/07_data_sources_streaming_recovery_monitoring_security.ipynb).
# PySpark Practice

A hands-on path from Spark fundamentals to production-grade data engineering. Each module pairs concise notes with runnable examples, exercises, hints, and worked solutions.

For the complete phased curriculum, job-readiness checklist, portfolio projects, and an honest coverage map, start with the [Complete PySpark and Data Engineering Learning Roadmap](PYSPARK_COMPLETE_LEARNING_ROADMAP.md).

## Start here

1. Open [notebooks/01_create_spark_session.ipynb](notebooks/01_create_spark_session.ipynb) to start a local Spark session and build your first DataFrame.
2. Run it in Jupyter, VS Code, or Google Colab. A Java runtime is needed for local Spark.
3. Try the [guided retail orders exercise](notebooks/02_guided_retail_orders_exercise.ipynb), then continue to the [advanced performance and streaming exercise](notebooks/03_advanced_performance_and_streaming.ipynb).
4. Learn incremental ingestion, CDC, replay safety, quality checks, and optional Delta Lake in [notebooks/04_incremental_lakehouse_quality.ipynb](notebooks/04_incremental_lakehouse_quality.ipynb).
5. Practice deeper window and RDD patterns, PySpark testing, Spark UI diagnostics, deployment, orchestration, and streaming recovery in [notebooks/05_production_operations_testing_windows_rdds.ipynb](notebooks/05_production_operations_testing_windows_rdds.ipynb).

## Learning roadmap

### 1. Python and distributed-data foundations
- Python collections, functions, lambdas, iterators, exceptions, and virtual environments
- Relational tables, schemas, data types, nulls, and basic SQL
- Why distributed computing is useful; parallelism, partitioning, and data locality
- Spark overview: driver, executors, cluster manager, application, job, stage, task, and DAG
- Lazy evaluation and fault tolerance

### 2. Environment and Spark sessions
- Installing PySpark and setting up Java
- Local mode versus a cluster; creating and configuring a `SparkSession`
- Application names, session reuse, SQL and runtime configuration
- Spark UI basics and application logs

### 3. DataFrame essentials
- Creating DataFrames from Python objects, files, and RDDs
- `Row`, inferred schemas, explicit `StructType`/`StructField` schemas
- Inspecting, selecting, renaming, filtering, sorting, and deduplicating
- Actions and transformations; narrow and wide transformations

### 4. Columns, expressions, and built-in functions
- The `pyspark.sql.functions` API; Boolean, arithmetic, conditional, and null-safe expressions
- String, regex, date, timestamp, numeric functions, parsing, and malformed input
- Null handling; avoiding Python loops where Spark expressions can work

### 5. Aggregations, joins, windows, and nested data
- Grouped and multi-level aggregations
- Windows: partitioning, ordering, frames, ranking, lag/lead, running totals, and tie behavior
- Calendar ranges with `rangeBetween` versus row frames with `rowsBetween`
- Inner, outer, semi, and anti joins; null keys and validation
- Unions, structs, arrays, maps, explode, and higher-order functions

### 6. Spark SQL and catalogs
- Temporary views, CTEs, subqueries, joins, aggregates, and window SQL
- Databases, tables, catalogs, and managed versus external tables
- DataFrame/SQL interoperability and logical/physical plans

### 7. Reading, writing, and table formats
- CSV, JSON, Parquet, ORC, reader/writer options, explicit schemas, and corrupt records
- Compression, partitioned folders, partition pruning, and write modes
- File sizing, small-file problems, and controlled schema evolution
- Delta Lake or Iceberg concepts: transactions, MERGE/CDC, time travel, compaction, and retention

### 8. RDDs and lower-level APIs
- RDD transformations/actions, key-value operations, and DataFrame interoperability
- `reduceByKey`, `aggregateByKey`, `combineByKey`, partitioning, `mapPartitions`, persistence, and checkpointing
- Closures, serialization, accumulators, and broadcast variables; choosing DataFrames for structured data

### 9. User-defined functions
- Why built-in SQL functions are usually preferred
- Python UDFs, Pandas UDFs, Arrow, type hints, null behavior, and testing

### 10. Performance and Spark internals
- Jobs, stages, tasks, DAG scheduling, Catalyst, and adaptive query execution
- Physical plans and Spark UI/event logs
- Partitions, repartition/coalesce, shuffle, skew, salting, and skew-aware joins
- Broadcast joins, caching/persistence, memory, garbage collection, and common bottlenecks
- Predicate pushdown, column pruning, file formats, and evidence-led tuning

### 11. Structured Streaming
- Streaming DataFrames, micro-batches, sources, and sinks
- Event time, processing time, windows, watermarks, state, late data, and output modes
- Checkpointing, recovery, delivery guarantees, idempotent sinks, and monitoring

### 12. Incremental pipelines, quality, and governance
- Bronze/silver/gold layers, incremental boundaries, CDC, replay, backfills, and idempotency
- Schema contracts/drift, quarantine, data quality metrics, freshness, and quality SLAs
- Lineage, catalogs, access control, privacy, retention, and secrets handling

### 13. Testing, deployment, and operations
- Deterministic unit and integration tests for values and schemas
- Packaging, dependency/version pinning, `spark-submit`, and cluster deployment
- Orchestration, retries, alerts, CI/CD, configuration, and safe backfills
- Monitoring task skew, shuffle, spills, failures, memory, and output files

### 14. Ecosystem and advanced topics
- Spark Connect and client/server workflows
- Pandas API on Spark and Arrow interoperability
- MLlib pipelines, estimators, and evaluation
- Graph processing with GraphFrames as an optional extension
- Lakehouse formats, catalogs, resource sizing, cost, and production architecture

### Ecosystem lab
- UDFs and Pandas UDFs with Arrow
- Nested structs, arrays, explode, and higher-order functions
- Spark SQL views, catalogs, and MLlib pipelines
- Optional Pandas API on Spark, Spark Connect, and Kafka

## Suggested projects

1. **CSV cleanup:** define schemas, clean nulls and invalid values, and write Parquet.
2. **Retail analytics:** join orders, customers, and products; calculate business metrics and window rankings.
3. **Skew investigation:** inspect a slow join, diagnose skew, and compare a tuned plan.
4. **Streaming metrics:** aggregate event-time data with watermarks and recover from a checkpoint.
5. **Incremental CDC pipeline:** deduplicate source changes, quarantine invalid events, and maintain a current-state table.
6. **Production capstone:** build a tested, configurable, observable batch pipeline with quality gates and a safe backfill path.

## Progress tracker

- [ ] 01 — Create a Spark session and first DataFrame
- [ ] 02 — Schemas, columns, and built-in functions
- [ ] 03 — Aggregations, joins, and window functions
- [ ] 04 — SQL, files, and nested data
- [ ] 05 — RDDs and user-defined functions
- [ ] 06 — Performance and query plans
- [ ] 07 — Structured Streaming
- [ ] 08 — Incremental pipelines, CDC, and data quality
- [ ] 09 — Testing, deployment, and operations
- [ ] 10 — Capstone

## Working principles

- Prefer DataFrames and built-in Spark expressions for structured data.
- Declare schemas for repeatable pipelines instead of relying on inference.
- Inspect plans and measurements before tuning.
- Keep local examples small, but reason about partitions and shuffles as if data were large.
- Record the Spark/Python versions used when examples depend on version-specific behavior.
- Treat retries and backfills as normal: design stable keys, deterministic transformations, and idempotent writes.

## More production practice

- JDBC and cloud data sources
- Streaming checkpoint recovery and stateful event-time considerations
- Event logs and the Spark History Server
- Cluster security: identities, secrets, encryption, permissions, and audit
