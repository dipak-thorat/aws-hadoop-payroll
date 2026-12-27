# Monthly payroll reconciliation on Hadoop

[![CI](https://github.com/thoratdataengineer-gif/aws-hadoop-payroll/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/thoratdataengineer-gif/aws-hadoop-payroll/actions/workflows/ci.yml)

**[Project flow and worked example](PROJECT_FLOW.md)** · Trace a January salary correction and a February payment through Hive and Spark.

Reconcile approved earnings, deductions and attendance by employee and month. Employee E1 has gross pay of 60,000.00 and net pay of 52,000.00. After a correction, January Engineering net pay totals 78,000.00.

## Detailed workflow

Follow the numbered steps down each panel. Side branches show controls, exceptions and recovery. The architecture describes the intended deployment. Sample results use synthetic records.

### 1. Import and register a payroll batch

[![Import and register a payroll batch, steps 1 to 5](workflow-1.svg)](workflow-1.svg)

[Open full size](workflow-1.svg) · [Read the code](import.sh)

### 2. Calculate employee pay

[![Calculate employee pay, steps 6 to 10](workflow-2.svg)](workflow-2.svg)

[Open full size](workflow-2.svg) · [Read the code](payroll.py)

### 3. Reconcile and publish monthly pay

[![Reconcile and publish monthly pay, steps 11 to 15](workflow-3.svg)](workflow-3.svg)

[Open full size](workflow-3.svg) · [Read the code](gold.sql)

## Performance and operations

[100,000-row SQL comparison](evidence/README.md) · [Query plans and raw trials](evidence/benchmark.json) · [Terraform monitoring](infra/README.md)

The CI benchmark compares the results of both query plans on each trial. Open the Spark job summary for task counts and shuffle metrics. The monitoring configuration is validated separately from a live deployment.

## Reproduce the result

Run from the repository root with Python 3.11 and synthetic data. No cloud account is required for the local runner.

```bash
python -m unittest -v
python pipeline.py
python pipeline.py
```

The second run prints replay for each input and preserves the report in report.db. Inspect the bronze, batches, versions, silver and gold objects in SQLite. The audit tuple gives input rows, newly recorded versions, rejects and repeated versions. Use `python pipeline.py data/full.csv` in a fresh checkout to inspect the initial state before processing data/changes.csv. See [sample output](example.txt).

## Correctness and recovery

* Input uses the exact CSV header in data/full.csv. Use canonical UTC timestamps and numeric sequences. Monetary columns use integer minor units internally. The sample expects two decimal places.
* A file digest protects against repeated delivery. The version ledger retains older corrections. Conflicting payloads at the same key, time and sequence stop the batch. A later valid timestamp wins, followed by numeric sequence.
* The SQLite runner commits each file atomically. Missing or extra CSV fields roll back the local file. Rows with the correct shape but invalid values are quarantined with reasons. An entirely invalid file rolls back. The Spark job checks the combined history and writes rejected rows separately.
* Both paths share contract.py, silver.sql and gold.sql. CI runs the local suite and compares Spark results to SQLite with Java 17, Python 3.11 and PySpark 3.5.6. Run `python check_spark.py` with those dependencies to reproduce the comparison.

The employee and period form one key. The example assumes a single currency (INR) and pre-prorated earnings. Paid days are checked against calendar days. The inputs are illustrative and do not implement statutory withholding rules.

## Hadoop runbook

Use an isolated Linux cluster with Sqoop, Hive and the S3A connector. Prepare a read-only payroll_export view with the same field order as data/full.csv. The export is headerless and requires simple fields without embedded delimiters. Configure JDBC_URL, READ_USER, PASSWORD_FILE (protected HDFS URI), HIVE_URL, S3_ROOT and a unique RUN_ID. Run `bash import.sh` to copy a full snapshot and register an HDFS partition. For incremental operation, restrict the export view to a frozen modification window with an overlap. Retain old partitions for replay.

```bash
spark-submit --master yarn --deploy-mode cluster --py-files contract.py,spark_job.py --files silver.sql,gold.sql payroll.py "$S3_ROOT/departments.csv" "$S3_ROOT/report/$RUN_ID"
```

Check employee count and gross less deductions against approved control totals before promoting this version or advancing the source window. Investigate failures using YARN logs. The HDFS path is the Hive source. DistCp maintains a separate S3 copy.

## Scope

This is an independent portfolio implementation using fictional data. Cloud adapters require separately provisioned resources and environment testing. Use isolated storage, scoped roles and encryption. Keep secrets and real records out of Git. The feed supports inserts and corrections. Source deletions require a separate tombstone contract.
