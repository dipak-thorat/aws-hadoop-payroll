# Hadoop payroll | Why a new month must keep the prior payslip

[Overview](README.md) · [Import script](import.sh) · [Hive table](raw.sql) · [Spark payroll job](payroll.py)

**Business rule.** The reporting grain is one employee per pay period. A January correction replaces January values. February creates another record for the same employee. Keying on employee alone would erase January pay.

**Scope.** This design reconciles synthetic, already prorated components. The source supplies provident fund and tax deductions. The job does not calculate statutory rates or prorate the amounts a second time.

## 1. Follow the data

[![AWS Hadoop Payroll flowchart with decisions and recovery paths](workflow.svg)](workflow.svg)

[Open the full-size flowchart](workflow.svg) · [import.sh](import.sh) · [payroll.py](payroll.py) · [gold.sql](gold.sql)

Diamonds show decisions, cylinders show storage and dashed arrows show retry paths. This design uses synthetic examples. Managed cloud services require separate validation.

Run `python test_workflow_output.py` from the repository root to check the SQL results below against fresh synthetic data.

### Storage and consumers

Spark checks department keys before writing rejects, employee detail and department totals. Silver is a temporary view. An operator must approve the totals before release. The local report verifies each department and month.

RUN_ID identifies a new batch. OUT means S3_ROOT/report/RUN_ID. For example, a January report can use s3a://demo-bucket/payroll/report/run42/employees/period=2026-01/.

| Handoff | Writer | Location and format | Reader and purpose |
|---|---|---|---|
| Extract | MySQL payroll_export view | Relational payroll rows | Sqoop reads a fixed column order over JDBC using one mapper. |
| Raw | Sqoop | HDFS /payroll/raw/RUN_ID · headerless comma-separated text | DistCp copies the batch to S3 before Hive registration. |
| Backup | DistCp | S3_ROOT/raw/RUN_ID · original text files | Operations can restore the batch. Normal Spark reads use HDFS through Hive. |
| Catalog | Beeline partition registration | Hive payroll_history · external TEXTFILE partition batch_path | payroll.py reads all registered partitions on YARN and retains batch provenance. |
| Silver | PySpark validation and silver.sql | Temporary Spark view silver · one revision per employee and month | gold.sql reads the view. The employee report uses the same DataFrame. No Silver file is created. |
| Lookup | Department owner | S3_ROOT/departments.csv · headered CSV | Spark checks for unique department IDs and missing links before reporting. |
| Rejects | payroll.py | OUT/rejected/ · Parquet | Payroll reviewers can investigate invalid monthly days, pay or deductions. |
| Employee detail | PySpark | OUT/employees/period=YYYY-MM/ · Parquet | Payroll staff can verify gross pay and net pay after PF and tax for one employee. |
| Gold | gold.sql and payroll.py | OUT/departments/period=YYYY-MM/ · Parquet | Finance can reconcile monthly days and totals. January D1 has 88,000 gross less 10,000 deductions, giving 78,000 net. |

<details>
<summary>Read all 15 steps as text</summary>

1. **MySQL export view** — Read the approved payroll_export columns in a fixed order. *Contract* — Amounts are already prorated. The source supplies tax and provident fund.
2. **Prepare the import** — Choose a fresh run ID and an S3A backup root. *Stop* — Invalid identifiers or missing credentials stop the import before data moves.
3. **Sqoop to HDFS** — Use one mapper to write headerless rows to /payroll/raw/RUN_ID. *Trade-off* — One reader limits source pressure. Check import duration before adding mappers.
4. **DistCp succeeded?** — Copy the HDFS batch to the separate S3 backup path. *No • stop* — Inspect the partial backup and original batch before registering a partition.
5. **Beeline and Hive** — Register the HDFS location in the external payroll_history table. *Partition* — raw.sql uses batch_path. The Hive read still points to HDFS after the backup.
6. **Spark on YARN** — Read registered Hive batches and the department CSV. *Input* — Retain history for corrections. Keep batch_path for tracing rejected input.
7. **Validate period and days** — Check the UTC timestamp and calendar limit for each employee. *Reject* — February 2026 allows 28 days. A value of 29 fails validation.
8. **Normalize components** — Convert basic, HRA, allowance, PF and tax to integer cents. *Reject* — Keep bad amounts and negative net pay out of payroll. E4 has a malformed basic amount.
9. **Unique version?** — Deduplicate identical rows and compare employee, month, time and sequence. *No • stop* — If payloads differ at the same version, request a corrected source record.
10. **Rank each payslip** — Partition by employee and period. Use the latest time and sequence. *Example* — E2 January net changes from 25,000 to 26,000. E1 February is a separate payslip.
11. **Department keys valid?** — Check blank values, duplicate keys and missing departments. *No • stop* — Repair the department lookup so the join cannot drop or multiply pay.
12. **Calculate employee totals** — Add basic, HRA and allowance. Subtract PF and tax to obtain net. *Example* — E1 January has 60,000 gross and 8,000 deductions, leaving 52,000 net.
13. **Aggregate by department** — Sum days, gross, deductions and net by department and month. *Sample result* — January Engineering has 2 employees and 54 paid days. 88,000 less 10,000 gives 78,000.
14. **Write Parquet outputs** — Partition employees and departments by period. Save rejects separately. *Recovery* — If a write fails, retain the last complete report and use a fresh output path.
15. **Approve monthly close** — Compare employee counts and pay totals to approved controls. *Release plan* — Promote only after approval. Use YARN logs and the run ID to trace discrepancies.

</details>

1. [import.sh](import.sh) selects eleven columns in a fixed order with one Sqoop mapper. A fresh run ID isolates the headerless extract under `/payroll/raw/`. The source contract requires comma-safe fields and canonical UTC timestamps.
2. DistCp copies the batch to S3. Beeline registers its HDFS path as a `batch_path` partition in [payroll_history](raw.sql). The backup and the Hive location serve different purposes.
3. [payroll.py](payroll.py) reads Hive history and [the department lookup](data/departments.csv). The CSV path in [spark_job.py](spark_job.py) offers a separate way to demonstrate the transformation with headered fixtures.
4. [The contract](contract.py) converts monetary strings to integer cents, checks calendar days and rejects negative net pay. A missing or duplicate department mapping must be resolved before reporting.
5. [Silver SQL](silver.sql) selects the latest version per employee and period. The job writes employee and department Parquet outputs partitioned by period, with rejects stored separately.

## 2. Work through the pay calculation

The [initial file](data/full.csv) contains E1 twice with identical January values. Keep one copy. E4 has an invalid basic amount. The three valid employee-period keys are E1, E2 and E3 for January.

For E1 the following Python example assumes `row` is a normalized January record.

```python
import sqlite3

with sqlite3.connect('file:report.db?mode=ro', uri=True) as db:
    db.row_factory = sqlite3.Row
    row = db.execute("SELECT * FROM silver WHERE employee_id='E1' AND period='2026-01'").fetchone()
gross = row["basic"] + row["hra"] + row["allowance"]
deductions = row["pf"] + row["tax"]
net = gross - deductions
assert (gross, deductions, net) == (6000000, 800000, 5200000)
print(gross, deductions, net)
```

**Observed after the local load**

```text
6000000 800000 5200000
```

In major units, 40,000 basic plus 15,000 housing allowance and 5,000 other allowance gives 60,000 gross. Subtract 4,800 and 3,200 to get **52,000 net**.

[The changes](data/changes.csv) raise E2's January basic by 1,000, taking net pay from 25,000 to 26,000. E1 also receives a February payment. Four employee-period keys now contribute to three department summaries.

| Period | Department | Employees | Paid days | Gross | Deductions | Net |
|---|---|---:|---:|---:|---:|---:|
| 2026-01 | Engineering | 2 | 54 | 88,000 | 10,000 | 78,000 |
| 2026-01 | Operations | 1 | 31 | 10,000 | 1,000 | 9,000 |
| 2026-02 | Engineering | 1 | 28 | 60,000 | 8,000 | 52,000 |

## 3. Check the report

This Spark SQL uses the normalized Silver view. Compare its net cents with [the department aggregation](gold.sql) after joining the lookup.

```sql
SELECT period, department_id, COUNT(*) AS employees,
       SUM(days_paid) AS paid_days,
       SUM(basic + hra + allowance - pf - tax) AS net_cents
FROM silver
GROUP BY period, department_id
ORDER BY period, department_id;
```

**Observed SQLite output**

```text
period | department_id | employees | paid_days | net_cents
2026-01 | D1 | 2 | 54 | 7800000
2026-01 | D2 | 1 | 31 | 900000
2026-02 | D1 | 1 | 28 | 5200000
```

January D1 should return 7,800,000 cents. Its 54 days are summed across employees. The calendar limit applies to each employee separately. For example, 29 days in February 2026 would fail validation.

## 4. Recovery and monitoring plan

- **Copy interrupted.** Verify the raw batch and backup before registering the Hive partition. Avoid importing into an existing target directory.
- **Conflicting version.** If two payloads share employee, period, modification time and sequence, request a corrected version. Arbitrary ordering could change a payslip.
- **Partial output.** Preserve the prior complete report. Write a new output path and reconcile employee counts, gross, deductions and net per period before promoting it.
- **Scale.** Inspect mapper duration, Hive partitions scanned, window shuffle and output file sizes. One mapper limits source pressure but may become the bottleneck. Track rejects separately from repeat records.

[Reference tests](test_pipeline.py) and [operational checks](test_operations.py) provide further examples. Any future monitoring screenshots should exclude personal identifiers and individual compensation.

<!-- controls -->
## Release controls

### Can an interrupted monthly close expose unapproved salaries?

The local close stages immutable inputs and compares employee detail with department totals. It checks independently supplied net cents for every department and period before replacing the published snapshot and checkpoint together. A rejected batch can remain staged. Readers must query released. The masked_pay view redacts employee IDs but is not an access boundary.

[Incremental close](month_close.py) · [Spark approval](verify_pay.py) · [Import window](import.sh)

```bash
python test_controls.py
```

**Observed local output** · Python 3.12, synthetic data. Timing varies.

```text
test_hold_unapproved (__main__.Controls.test_hold_unapproved) ... ok
test_mask (__main__.Controls.test_mask) ... ok
test_restart (__main__.Controls.test_restart) ... ok

----------------------------------------------------------------------
Ran 3 tests in 0.015s

OK
```

Supply a new run ID and frozen inclusive bounds using the previous checkpoint minus 48 hours. A caller can calculate these with window after the first close. In Spark, APPROVED_PARQUET must contain period, department_id, employees, paid_days, gross_cents, deductions_cents and net_cents. Only consume a report after OUT/_approval has a completed JSON write. Restrict employee detail to payroll staff. The approved reference in CI is a synthetic fixture.

Hadoop keeps the active files on HDFS, the partition metadata in Hive and a backup in S3. A lakehouse alternative would keep the source objects in S3, register the catalog there and merge by employee and period in Delta. That avoids a separate HDFS backup step but introduces transaction-log maintenance and different access policies. The CI example compares monthly scans and Parquet file counts. Coalescing to one writer is only a small-data experiment.


Use a fresh SQLite file for the two closes. Each tuple gives the released timestamp and combined net cents across the approved periods.

```bash
python month_close.py close.db data/full.csv data/initial_controls.json
```

```text
('2026-02-01T12:00:00Z', 8600000)
```

```bash
python month_close.py close.db data/changes.csv data/final_controls.json
```

```text
('2026-02-02T12:00:00Z', 13900000)
```
