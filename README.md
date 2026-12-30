# PayFlow | Enterprise Transaction Lakehouse & Data Quality Platform

Week 1 delivers two independent local ingestion paths. Python 3.11 is the only runtime dependency. Use the repository root for all commands.

## Primary source | Olist historical snapshot

Download the original [Brazilian E-Commerce dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) as data/olist-download.zip. Keep the archive intact. The local workspace already has this download.

```powershell
python payflow.py olist data/olist-download.zip
python -m unittest -v
```

The importer expects exactly nine original CSV filenames. It streams each file to staging, checks header uniqueness, row widths and nonempty data, then publishes the original bytes together under data/raw/olist/batch=<archive SHA-256>/. The manifest records UTC ingestion time, source, batch ID, file names, columns, byte counts, row counts and checksums. Only read published batch directories. Reruns verify file hashes and skip matching snapshots. Repackaging the ZIP changes its ID, so choose one snapshot for the initial load. A failed import restarts from the archive. Use one writer.

| Table | Observed rows | Use |
| --- | ---: | --- |
| Orders | 99,441 | Order lifecycle |
| Customers | 99,441 | Join customer_id to orders and examine customer_unique_id across purchases |
| Order items | 112,650 | Product and seller detail |
| Order payments | 103,886 | Payment sequence within an order |
| Products | 32,951 | Catalogue |
| Sellers | 3,095 | Merchant dimension |
| Reviews | 99,224 | Feedback |
| Geolocation | 1,000,163 | Location reference |
| Category translations | 71 | English category labels |

An order with two items and three payments produces six rows in a direct join. Aggregate each detail table to order level before joining for order totals. Keep payment and item facts separate for detailed analysis.

Olist is historical. Future change events and contact fields will be synthetic and labelled separately. Keep the payment simulator's INR amounts and failure statuses out of Olist metrics.

## Optional API exercise

```powershell
python payflow.py --day 2026-01-01
```
The job starts a temporary loopback HTTP server, fetches payment pages and generates two reference snapshots. Inspect `data/landing/date=2026-01-01/`. All records are synthetic. No account or package installation is required.

| File | Expected contents |
| --- | --- |
| payments-*.json | Two response envelopes with items and next. 1,001 rows, 1,000 distinct transaction IDs. The last repeats the first. |
| customers.csv | 100 customers. IDs 0 and 99 share an email, a match candidate requiring review. |
| merchants.json | 10 merchants with IDs 0 through 9. |
| manifest.json | Fixture version, requested count, observed rows and SHA-256 per source file. |

Amounts are integer paise. Event times are UTC. For this sample, expect 77 failed and 923 successful payments after deduplication. The duplicated event is a failure, so counting raw rows inflates the failure rate.

A single writer stages each day and publishes by directory rename. A failed fetch leaves the day unpublished. Retry the same command to restart that day. A completed day is skipped after configuration and checksum verification. If verification fails, inspect the batch before replacing anything. Use a fresh date for a different `--count`. The manifest detects accidental changes and is stored alongside the files. Customer and merchant files are generated directly in staging. External file ingestion and page-level resume are future work.


## Week 2 | Olist Bronze

From the repository root with Python 3.11 and Java 17, set up once in PowerShell. Use a fresh environment on a new machine.

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install ".[bronze]"
New-Item -ItemType Directory -Force data/spark-jars
foreach ($artifact in 'delta-spark_2.12','delta-storage') {
    $jar = "$artifact-3.3.2.jar"
    curl.exe -fsSL "https://repo.maven.apache.org/maven2/io/delta/$artifact/3.3.2/$jar" -o "data/spark-jars/$jar"
}
```

After landing exactly one Olist snapshot, run the following from the root.

```powershell
.\.venv\Scripts\python -m src.payflow.bronze
.\.venv\Scripts\python -m unittest -v
```

Spark uses two local threads, a 1 GB driver heap and UTC. CSV values stay strings through Bronze. Empty fields follow Spark CSV null handling. Multiline review text and duplicates remain intact. Raw files retain the original bytes. Each row adds _source_file, _source_system, _batch_id, _ingested_at (the raw manifest time) and _record_hash (SHA-256 of Spark JSON over ordered source fields).

For local Windows writes, the driver streams 10,000-row Arrow batches to delta-rs. This path is for the laptop and limits throughput. Each table in data/bronze/olist has its own transaction log. A replay checks source hashes and verifies existing table counts, source filename and batch ID without creating another version. This does not compare every stored value. A different snapshot requires separate handling. Use a single writer. A run interrupted between tables can resume by rerunning the command. Inspect incomplete tables before recovery.


## Architecture and 12-week delivery plan

On the 8 GB laptop run one heavy workload at a time. Start with local files and small Spark samples. Use Docker profiles for PostgreSQL and Airflow when needed. Delta is the analytical system of record. PostgreSQL 16+ holds operational metadata, pipeline runs and selected serving projections. Keep all source data under ignored data/ and credentials in .env. Use src/payflow for pipeline logic and notebooks for exploration. Add modules as features arrive.

| Week | Deliverable and verification |
| --- | --- |
| 1 | Completed Olist raw snapshot and independent API simulator. Verify replay, corruption detection and failure cleanup. |
| 2 | Pin PySpark 3.5.x and Delta Lake 3.x. Load Bronze with filename, UTC ingestion time, batch ID, source system and record hash. Reconcile counts on replay and inspect Delta history. |
| 3 | Silver PySpark and SQL. Validate types, nulls, business keys and references. Separate duplicates, conflicting versions and valid multiple payments. |
| 4 | Add quarantine with reason codes and quality thresholds. Inject missing product attributes, invalid amounts and orphan IDs. Reconcile accepted and rejected counts. |
| 5 | Generate simulated insert, update and delete events. Checkpoint applied batches, handle late orders, test Delta MERGE, schema enforcement, evolution and time travel. Replay without changing results. |
| 6 | Customer MDM. Normalize synthetic emails and phones, score deterministic match candidates, review ambiguity and apply survivorship. Retain source-to-master mappings. |
| 7 | SCD Type 2. Simulate address changes and check non-overlapping periods, one current version and historical joins. |
| 8 | Gold star schema with fact_orders, fact_payments, dim_customers, dim_products, dim_sellers and dim_date. Reconcile daily totals. Use simulator for merchant failure rates and suspicious activity rules. |
| 9 | Docker, PostgreSQL 16+ run log and Airflow DAG. Test dependencies, retries, notifications, freshness checks, logs and recovery of one failed date. |
| 10 | FastAPI and dashboard. Compare selected PostgreSQL projections to Gold. Test GET /orders/daily, /customers/{customer_id}, /quality/issues, /pipeline/runs and /metrics/summary. |
| 11 | GitHub Actions tests and lint. Benchmark selected NYC TLC monthly Parquet data separately. Record plans, shuffles, partition choices and timings. Compare a small Databricks Free Edition workload and optional AWS S3 sample within verified free limits. |
| 12 | Read-only AI incident investigator. Evaluate against seeded failures using redacted logs. Require evidence, uncertainty and manual recovery decisions. Publish incident walkthrough and benchmark report. |

Cloud access is optional. Keep the local demonstration independently reproducible. No CDC, orchestration or serving workloads have been implemented yet.


### Inspect the original Delta versions

Run `.\.venv\Scripts\python -m src.payflow.inspect_bronze` to read version 0 of every Bronze table and summarize orders by status with Spark SQL. On this Windows machine the native Spark Delta reader fails because the Hadoop NativeIO Windows library is missing. The inspection command uses delta-rs to resolve the active files at a specific version and Spark to read those exact Parquet files. Only use this helper for the simple unpartitioned protocol-1 tables generated here. Never glob all Parquet files across Delta versions.
