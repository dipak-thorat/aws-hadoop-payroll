# Monthly payroll reconciliation on Hadoop

[![CI](https://github.com/thoratdataengineer-gif/aws-hadoop-payroll/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/thoratdataengineer-gif/aws-hadoop-payroll/actions/workflows/ci.yml)

**[Project flow and worked example](PROJECT_FLOW.md)** · Trace a January salary correction and a February payment through Hive and Spark.

Reconcile approved earnings, deductions and attendance by employee and month. Employee E1 has gross pay of 60,000.00 and net pay of 52,000.00. After a correction, January Engineering net pay totals 78,000.00.

<!-- controls -->
**24 local tests passed** · [Failure and recovery example](PROJECT_FLOW.md#release-controls) · [Test code](test_controls.py)

Can an interrupted monthly close expose unapproved salaries? The local close stages immutable inputs and compares employee detail with department totals. It checks independently supplied net cents for every department and period before replacing the published snapshot and checkpoint together. A rejected batch can remain staged. Readers must query released. The masked_pay view redacts employee IDs but is not an access boundary.

<!-- end controls -->

## Detailed workflow

[![AWS Hadoop Payroll flowchart with decisions and recovery paths](workflow.svg)](workflow.svg)

[Open the full-size flowchart](workflow.svg) · [import.sh](import.sh) · [payroll.py](payroll.py) · [gold.sql](gold.sql)

Diamonds show decisions, cylinders show storage and dashed arrows show retry paths. This design uses synthetic examples. Managed cloud services require separate validation.

[Storage and consumers](PROJECT_FLOW.md#storage-and-consumers)

## Performance and operations

[100,000-row SQL comparison](evidence/README.md) · [Query plans and raw trials](evidence/benchmark.json) · [Terraform monitoring](infra/README.md)

The CI benchmark compares the results of both query plans on each trial. Open the Spark job summary for task counts and shuffle metrics. The monitoring configuration is validated separately from a live deployment.

## Reproduce the result

Run from the repository root with Python 3.11 and synthetic data. No cloud account is required for the local runner.

### Check the Gold report

Run this command from the repository root. It loads the synthetic files into a fresh SQLite database, prints Gold and tests the [walkthrough queries](PROJECT_FLOW.md). It does not change saved data.

```bash
python -u test_workflow_output.py
```

**Observed output**

```text
period | department_id | department | employees | paid_days | gross_cents | deductions_cents | net_cents
2026-01 | D1 | Engineering | 2 | 54 | 8800000 | 1000000 | 7800000
2026-01 | D2 | Operations | 1 | 31 | 1000000 | 100000 | 900000
2026-02 | D1 | Engineering | 1 | 28 | 6000000 | 800000 | 5200000
.
----------------------------------------------------------------------
Ran 1 test in 0.003s

OK
```

<details>
<summary>Read the SQL and its result</summary>

```sql
SELECT * FROM gold ORDER BY period, department_id;
```

```text
period | department_id | department | employees | paid_days | gross_cents | deductions_cents | net_cents
2026-01 | D1 | Engineering | 2 | 54 | 8800000 | 1000000 | 7800000
2026-01 | D2 | Operations | 1 | 31 | 1000000 | 100000 | 900000
2026-02 | D1 | Engineering | 1 | 28 | 6000000 | 800000 | 5200000
```

</details>

### Reproduce the local run

These results use a clean checkout and Python 3.12. Amounts in cents use two decimal places. Runtime varies. The cloud workflow above describes the deployment design.

Run the local suite, including the workflow output check

```bash
python -m unittest -v
```

**Observed output summary**

```text
Ran 24 tests in 0.085s

OK
```

Load both input files

```bash
python pipeline.py
```

**Observed output**

```text
data/full.csv (5, 3, 1, 1)
data/changes.csv (2, 2, 0, 0)
{"period": "2026-01", "department_id": "D1", "department": "Engineering", "employees": 2, "paid_days": 54, "gross_cents": 8800000, "deductions_cents": 1000000, "net_cents": 7800000}
{"period": "2026-01", "department_id": "D2", "department": "Operations", "employees": 1, "paid_days": 31, "gross_cents": 1000000, "deductions_cents": 100000, "net_cents": 900000}
{"period": "2026-02", "department_id": "D1", "department": "Engineering", "employees": 1, "paid_days": 28, "gross_cents": 6000000, "deductions_cents": 800000, "net_cents": 5200000}
```

Replay the same files

```bash
python pipeline.py
```

**Observed output**

```text
data/full.csv replay
data/changes.csv replay
{"period": "2026-01", "department_id": "D1", "department": "Engineering", "employees": 2, "paid_days": 54, "gross_cents": 8800000, "deductions_cents": 1000000, "net_cents": 7800000}
{"period": "2026-01", "department_id": "D2", "department": "Operations", "employees": 1, "paid_days": 31, "gross_cents": 1000000, "deductions_cents": 100000, "net_cents": 900000}
{"period": "2026-02", "department_id": "D1", "department": "Engineering", "employees": 1, "paid_days": 28, "gross_cents": 6000000, "deductions_cents": 800000, "net_cents": 5200000}
```

The second pipeline run prints replay for each input and preserves the report in report.db. Inspect the bronze, batches, versions, silver and gold objects in SQLite. The audit tuple gives input rows, newly recorded versions, rejects and repeated versions. Use `python pipeline.py data/full.csv` in a fresh checkout to inspect the initial state before processing data/changes.csv. See [sample output](example.txt).

## Correctness and recovery

* Input uses the exact CSV header in data/full.csv. Use canonical UTC timestamps and numeric sequences. Monetary columns use integer minor units internally. The sample expects two decimal places.
* A file digest protects against repeated delivery. The version ledger retains older corrections. Conflicting payloads at the same key, time and sequence stop the batch. A later valid timestamp wins, followed by numeric sequence.
* The SQLite runner commits each file atomically. Missing or extra CSV fields roll back the local file. Rows with the correct shape but invalid values are quarantined with reasons. An entirely invalid file rolls back. The Spark job checks the combined history and writes rejected rows separately.
* Both paths share contract.py, silver.sql and gold.sql. CI runs the local suite and compares Spark results to SQLite with Java 17, Python 3.11 and PySpark 3.5.6. Run `python check_spark.py` with those dependencies to reproduce the comparison.

The employee and period form one key. The example assumes a single currency (INR) and pre-prorated earnings. Paid days are checked against calendar days. The inputs are illustrative and do not implement statutory withholding rules.

## Hadoop runbook

Use an isolated Linux cluster with Sqoop, Hive and the S3A connector. Prepare a read-only payroll_export view with the same field order as data/full.csv. The export is headerless and requires simple fields without embedded delimiters. Configure JDBC_URL, READ_USER, PASSWORD_FILE (protected HDFS URI), HIVE_URL, S3_ROOT and a unique RUN_ID. Run `bash import.sh` to copy a full snapshot and register an HDFS partition. For incremental operation, set LOWER_UTC and UPPER_UTC to a frozen inclusive UTC window (YYYY-MM-DDTHH:MM:SSZ). Use a 48-hour overlap. Set APPROVED_PARQUET to independent control totals with the Gold schema. Retain old partitions for replay.

```bash
spark-submit --master yarn --deploy-mode cluster --py-files contract.py,spark_job.py,verify_pay.py --files silver.sql,gold.sql payroll.py "$S3_ROOT/departments.csv" "$S3_ROOT/report/$RUN_ID" "$APPROVED_PARQUET"
```

Check employee count and gross less deductions against approved control totals before promoting this version or advancing the source window. Investigate failures using YARN logs. The HDFS path is the Hive source. DistCp maintains a separate S3 copy.

## Scope

This is an independent portfolio implementation using fictional data. Cloud adapters require separately provisioned resources and environment testing. Use isolated storage, scoped roles and encryption. Keep secrets and real records out of Git. The feed supports inserts and corrections. Source deletions require a separate tombstone contract.
