# Complete PySpark and Data Engineering Learning Roadmap

A structured path from first principles to production-ready Spark work. It combines PySpark skills with the adjacent capabilities expected in data engineering roles.

> **Realistic goal:** this guide can help you build demonstrable skills for many data engineering roles that use Spark. No single tool guide can guarantee a job or cover every employer's cloud, warehouse, orchestration, and interview requirements. PySpark is usually one part of the job; SQL, data modeling, cloud/storage, reliability, and communication matter too.

## How to use this guide

1. Follow the phases in order. Do not start with performance tuning before you can explain the transformation's output and correctness.
2. For each topic: read a short reference, write the code yourself, state the expected result, run it, inspect the schema/plan, and add a correctness check.
3. Keep a learning log with Spark/Python/Java versions, errors, plan observations, and decisions.
4. Use small local data to learn behavior. Never infer production performance from tiny local benchmarks.
5. Treat notebooks as a learning interface. For a real pipeline, move reusable logic into tested Python modules and submit a repeatable job.
6. Mark a topic complete only when you can explain it and solve a small variation without copying the solution.

## Priority levels

- **Core** — expected for a general PySpark/data engineering role.
- **Production** — needed to operate dependable pipelines.
- **Specialization** — valuable for particular teams/platforms; learn after the core unless a target role asks for it.

## Phase 0 — Programming and data foundations

**Core**

- Python: variables, collections, comprehensions, functions, modules, exceptions, iterators, type hints, context managers, virtual environments, package installation.
- SQL: SELECT, filtering, joins, grouping, HAVING, subqueries/CTEs, window functions, NULL semantics, keys, constraints, query plans.
- Data formats and database basics: rows/tables, schemas, primary/business keys, transactions, normalized versus analytical models.
- Git: clone, branch, diff, commit, merge/rebase basics, ignore files, review a change.
- Command line and Linux basics: paths, processes, environment variables, logs, exit codes, shell pipelines.
- Basic networking: DNS, host/port, TLS, service endpoints; useful when connecting Spark to a database or cluster.

**Ready when:** you can write a SQL join/aggregation and a small Python function, explain null behavior, use Git to save a change, and read an error traceback.

## Phase 1 — Spark's execution model

**Core**

- Why distributed processing: data volume, parallelism, fault tolerance, data locality, and the cost of moving data.
- Architecture: driver, executors, cluster manager, application, SparkSession/SparkContext, jobs, stages, tasks, DAG.
- Lazy evaluation, transformations/actions, lineage, task retries, and shuffle boundaries.
- DataFrames and Spark SQL as the primary structured APIs; RDDs as the lower-level abstraction.
- Local mode versus cluster mode; application lifecycle and session configuration.
- Schemas, Spark SQL data types, Rows, nulls, timestamps, time zones, and ANSI/casting behavior.

**Practice:** create DataFrames with explicit schemas; predict which lines trigger a job; inspect a simple plan.

## Phase 2 — DataFrame and SQL fluency

**Core**

- Select/alias/rename/drop, filter, sort, limit, distinct/deduplicate, unions.
- Column expressions; conditionals; string, regex, numeric, date/time, and null-handling functions.
- Aggregation: count/sum/avg/min/max, conditional aggregates, grouping sets where relevant.
- Joins: inner/outer/semi/anti, key correctness, duplicate columns, null keys, cardinality checks, skewed keys.
- Window functions: partition/order/frame, row_number/rank/dense_rank, lag/lead, running and rolling metrics, ties, rowsBetween versus rangeBetween.
- Nested data: structs, arrays, maps, explode, higher-order functions, JSON parsing and schema definition.
- Spark SQL: temporary views, CTEs, subqueries, SQL/DataFrame interoperability, catalogs and table metadata.
- UDFs: native expression first; scalar Python UDF, Pandas UDF/Arrow, mapInPandas/applyInPandas when justified; null and type contracts.

**Ready when:** you can implement the same result in SQL and DataFrame APIs, test edge cases, and explain why a Python UDF may cost more than a built-in expression.

## Phase 3 — File formats, sources, and data modeling

**Core**

- CSV/JSON for interchange; Parquet and ORC for analytical workloads; compression and schema inference versus explicit schemas.
- Read/write options, corrupt records, append/overwrite/error/ignore modes, partition discovery, predicate pushdown, column pruning.
- Partition design: query filters, partition cardinality, file size, partition pruning, small-file risks.
- JDBC ingestion and publishing: driver classpath, fetch size, bounds/partition column, safe connection parallelism, transactions/upserts and database load.
- Object storage and Hadoop filesystem connectors: identity, paths, consistency, region/network, and connector deployment.
- Modeling: facts/dimensions, grain, keys, slowly changing dimensions, snapshots, late-arriving facts, deduplication.
- Table formats: learn the transaction-log/manifest concepts and choose one in a real environment:
  - Delta Lake: ACID log, MERGE, schema enforcement/evolution, history/time travel, change data feed, compaction/OPTIMIZE, VACUUM/retention.
  - Apache Iceberg or Apache Hudi: snapshots, metadata, evolution, partition transforms, upserts/change capture, engine/catalog compatibility.
- Understand what is format-specific versus a general Spark DataFrame capability. Do not try to master every table format at once.

**Ready when:** you can ingest messy input with a stable schema, validate counts and keys, write a queryable table, and explain how a retry/backfill avoids duplicate business rows.

## Phase 4 — RDDs and lower-level work

**Core literacy; selective production use**

- RDD creation, transformations, actions, key-value RDDs, partitions, lineage, serialization/closures.
- reduceByKey, aggregateByKey, combineByKey; mapPartitions; partitionBy; broadcast variables; accumulators.
- Persistence levels, checkpoint directories, checkpoint versus cache, driver/executor boundaries.
- Convert between RDDs and DataFrames; know when DataFrames enable better optimization and schema handling.
- RDDs are useful for lower-level/unstructured operations or legacy APIs; prefer DataFrames for structured data unless evidence supports otherwise.

**Ready when:** you can aggregate keyed values without collecting a large RDD and explain the shuffle/serialization costs.

## Phase 5 — Performance and Spark internals

**Core for mid-level roles; production for all pipeline owners**

- Logical and physical plans; explain modes; Catalyst optimization, code generation, statistics, and plan changes.
- Jobs/stages/tasks; narrow versus wide transformations; exchanges/shuffles, sort, hash aggregate.
- Partition sizing; repartition versus coalesce; file partitions versus shuffle partitions.
- Join strategies: broadcast hash, sort-merge, shuffle hash; broadcast thresholds and memory risk.
- Skew diagnosis and mitigation: AQE skew handling, salting, pre-aggregation, skew-aware joins.
- Predicate pushdown, projection/column pruning, partition pruning, file statistics.
- Cache/persist only for expensive reused data; storage levels, materialization, unpersist.
- Executor/driver memory, overhead, garbage collection, spill, parallelism, serialization, network and disk bottlenecks.
- Measure representative workloads; compare equivalent outputs, runtime distributions, shuffle bytes, spill, task skew, and cost.
- Avoid cargo-cult tuning: a configuration that helps one dataset/cluster may harm another.

**Ready when:** given a slow query, you can use the plan and Spark UI to identify a likely bottleneck, propose one change, verify output, and measure it.

## Phase 6 — Reliable batch and incremental pipelines

**Core**

- Bronze/raw, validated/clean, and serving/aggregate layers as an architecture pattern, not a mandatory naming scheme.
- Batch versus incremental boundaries; source offsets, watermarks, high-water marks, file manifests, CDC event IDs/sequences.
- Idempotent processing, deterministic transformations, duplicate handling, replay, backfills, late data, deletes, and merge/upsert semantics.
- Schema contracts and drift: additive vs incompatible change, quarantine, controlled evolution, producer/consumer compatibility.
- Data quality: required fields, uniqueness, referential integrity, accepted ranges, freshness, volume anomalies, reconciliation, quality SLAs.
- Lineage, ownership, run metadata, audit, retention, privacy classification, masking, access policy.
- Failure handling: atomic publication, temp/staging paths, commit markers, retry boundaries, partial output cleanup.
- Small-file handling and compaction; storage layout and lifecycle.

**Ready when:** you can rerun a failed partition and explain why it neither loses data nor duplicates published business records.

## Phase 7 — Structured Streaming

**Core for streaming roles; useful literacy for many data engineers**

- Streaming DataFrames, micro-batches, triggers, sources/sinks, checkpointing, output modes.
- Event time versus processing time, windows, watermarks, late data, stateful aggregations.
- Deduplication, stream-static and stream-stream joins, state retention, state store and state growth.
- Kafka: key/value bytes, parsing/serialization, offsets, startingOffsets, partitions, consumer lag, connector packaging.
- Recovery from checkpoints, query identity, state schema compatibility, reprocessing, sink idempotency.
- Delivery semantics: reason about end-to-end guarantees from source and sink behavior; do not claim exactly-once solely because Spark checkpoints.
- Monitor input rate, processing rate, trigger duration, watermark, state size, lag, failures, and sink progress.
- Test recovery, late/duplicate events, replay, and schema changes.

**Ready when:** you can describe what is checkpointed, what happens after a restart, which events may be dropped as too late, and how output duplication is prevented.

## Phase 8 — Testing, packaging, deployment, and orchestration

**Production**

- Unit-test transformations with deterministic small DataFrames; compare rows and schemas.
- Test empty input, nulls, duplicates, malformed values, boundaries, and ordering assumptions.
- Integration tests with temporary files/tables and representative read-transform-write paths.
- Package reusable code, configuration, dependency lock/pins, JVM/connector dependencies, and environment settings.
- Submit jobs with spark-submit or managed platform jobs; understand client versus cluster deploy mode and logs.
- Orchestration (Airflow, Dagster, Prefect, cloud-native workflows, or managed platform): dependencies, retries, timeouts, sensors, parameters, backfills, concurrency, alerting.
- CI/CD: lint/type checks, tests, artifact build, environment promotion, deployment rollback, data migration controls.
- Infrastructure basics: permissions, storage paths, networking, compute profiles, secrets, cost tags. Learn Terraform/IaC if your target roles expect it.
- Config separation: dev/test/prod without branching business logic.

**Ready when:** a clean environment can build, test, and submit your job with parameters and no secret values in source control.

## Phase 9 — Monitoring, security, and operations

**Production**

- Live Spark UI: SQL/query, stages, tasks, executors, storage, environment.
- Persist event logs and use Spark History Server for completed applications.
- Metrics/logging: duration, rows read/written, rejected records, freshness, watermark, shuffle/spill, retries, failures, cost.
- Alerting, runbooks, ownership, incident triage, retry/recovery procedures, on-call handoff.
- Least privilege, workload identity, secret manager, credential rotation, TLS/network controls, UI/log access, audit.
- Protect sensitive data in logs, checkpoints, event logs, temporary files, and notebook outputs.
- Capacity planning and cost controls: autoscaling behavior, skew, idle clusters, file layout, storage retention.
- Version and security updates for Spark, Python, Java, Hadoop, connectors, and table-format libraries.

**Ready when:** you can trace a failed/stale pipeline from an alert to a cause, repair/replay safely, and explain who can access data and logs.

## Phase 10 — Specializations

**Learn based on the roles you target**

- **Lakehouse/table formats:** Delta, Iceberg, or Hudi deeply, including catalog and cloud integration.
- **Cloud platform:** AWS Glue/EMR, Azure Databricks/Synapse, or GCP Dataproc/Databricks/BigQuery integration. Pick one platform first; concepts transfer, setup does not.
- **Orchestration:** Airflow or your employer's managed workflow service.
- **Streaming platform:** Kafka, cloud event hubs, schema registry, partitioning and consumer operations.
- **Analytics engineering:** dbt, dimensional modeling, semantic/metrics layer, warehouse SQL.
- **Advanced Spark APIs:** Spark Connect, Pandas API on Spark, Arrow/Pandas APIs, custom data sources.
- **Machine learning:** MLlib feature/pipeline/evaluation/tuning; learn only if the role uses Spark ML.
- **Graph and domain-specific processing:** GraphFrames or other libraries only when there is a real use case.
- **Scala:** not required for every PySpark role, but helpful for Spark internals, JVM stack traces, custom connectors, and Scala-heavy teams.

## Portfolio projects — build these, not just tutorial notebooks

### Project A: Batch lakehouse pipeline
Ingest a public orders dataset; enforce schema; quarantine invalid rows; deduplicate; enrich with dimensions; publish silver/gold tables; include data quality checks, tests, logs, and a parameterized backfill.

### Project B: Incremental CDC
Generate inserts/updates/deletes with stable event IDs and source versions. Maintain current state in one table format, make reruns idempotent, demonstrate history/recovery, and document schema evolution and retention.

### Project C: Streaming events
Consume Kafka if available, or begin with the local file source. Parse events, validate, handle event time/duplicates/late data, checkpoint, write to an idempotent sink, and demonstrate restart and monitoring. Clearly document what the local version does not simulate.

For each project include: architecture diagram, setup instructions, sample data, expected outputs, tests, failure/recovery steps, cost/performance notes, security notes, and a short decision record. A polished, working project is stronger evidence than a list of topics.

## Job-readiness checklist

You should be able to:

- Write SQL with joins, windows, and CTEs and explain the result.
- Build a PySpark batch pipeline with explicit schemas, validations, joins, aggregations, and outputs.
- Handle reruns, incremental input, data quality failures, schema changes, and backfills.
- Read an execution plan; explain a shuffle, skew, broadcast join, partition choice, and cache decision.
- Debug a slow or failed job using Spark UI/event logs and inspect driver/executor errors.
- Explain streaming event time, watermark, checkpoint, output mode, state, and sink semantics.
- Write tests for both transformed values and schema; package and submit an application.
- Describe how the job gets credentials, reads/writes data, is monitored, retried, secured, and cost-controlled.
- Discuss trade-offs clearly and show evidence from your project.

## Current repository coverage map

| Repo material | Main purpose | What to treat as optional or platform-dependent |
|---|---|---|
| [01 — Spark session](notebooks/01_create_spark_session.ipynb) | Session, first DataFrame, transformations, SQL | Local Java/PySpark setup |
| [02 — Guided retail](notebooks/02_guided_retail_orders_exercise.ipynb) | Beginner mental model, schemas, cleaning, core analytics | Small synthetic/local data |
| [03 — Advanced performance and streaming](notebooks/03_advanced_performance_and_streaming.ipynb) | Skew, salting, joins, partitions, cache, AQE, windows, RDD, streaming | Local benchmarks are not production measurements |
| [04 — Incremental lakehouse and quality](notebooks/04_incremental_lakehouse_quality.ipynb) | CDC, idempotency, quarantine, Delta MERGE/history | Delta package setup and version compatibility |
| [05 — Production operations](notebooks/05_production_operations_testing_windows_rdds.ipynb) | Deeper windows/RDD, assertions, plans, deployment/orchestration | Cluster deployment is a design exercise |
| [06 — Ecosystem APIs](notebooks/06_pyspark_ecosystem_apis_mllib_connect_kafka.ipynb) | UDFs, nested data, SQL, MLlib and integrations | Connect needs a server; Kafka needs a broker/connector; Pandas APIs need dependencies |
| [07 — Data sources and reliability](notebooks/07_data_sources_streaming_recovery_monitoring_security.ipynb) | JDBC/cloud patterns, file checkpoint recovery, History Server, security | JDBC/cloud need services and drivers; security needs a real platform |

### Honest current gaps

The repo now has broad topic coverage, but it is a learning repository, not a complete production environment:
- Some sections are templates or discussion prompts because credentials, a database, Kafka broker, cloud account, or Spark cluster are not included.
- The optional Delta/Kafka/Pandas/Connect examples depend on compatible versions and services. Check official compatibility/setup documentation when installing.
- Not every notebook has been run end-to-end in every runtime (local Windows, Linux, Colab, and managed clusters differ). Structural JSON validity does not prove runtime success.
- It does not teach every cloud's IAM, catalog, networking, deployment, or managed orchestration UI. Choose one target platform and add a platform-specific project.
- It does not replace deeper Python, SQL, data modeling, interview practice, or experience operating pipelines.

## Recommended first study sequence

1. Finish notebooks 01 and 02; make sure the Spark and SQL basics feel comfortable.
2. Complete notebook 03; explain each shuffle and compare plans before applying a tuning technique.
3. Complete notebooks 04 and 05; focus on safe reruns, testable transformations, and operational reasoning.
4. Work through notebook 06; skip unavailable integrations initially and return after choosing a platform.
5. Complete notebook 07; run the file checkpoint/restart lab and write down how you would adapt it to your target source/sink.
6. Build Project A, then B or C depending on the jobs you want.
7. Pick one cloud/lakehouse platform from real job postings in your location and build/deploy one project there.
8. Use the job-readiness checklist to identify weak areas, then practice explaining your decisions aloud.

## Official references

Use the documentation matching the Spark and platform versions you actually run:

- [Apache Spark documentation](https://spark.apache.org/docs/latest/)
- [PySpark API and guides](https://spark.apache.org/docs/latest/api/python/)
- [Spark SQL tuning](https://spark.apache.org/docs/latest/sql-performance-tuning.html)
- [Spark data sources](https://spark.apache.org/docs/latest/sql-data-sources.html) and [JDBC](https://spark.apache.org/docs/latest/sql-data-sources-jdbc.html)
- [Structured Streaming](https://spark.apache.org/docs/latest/streaming/index.html) and [Kafka integration](https://spark.apache.org/docs/latest/streaming/structured-streaming-kafka-integration.html)
- [Monitoring and event logs](https://spark.apache.org/docs/latest/monitoring)
- [Spark security](https://spark.apache.org/docs/latest/security.html)
- [Delta Lake releases and compatibility](https://docs.delta.io/releases/) (for the optional Delta lab)
