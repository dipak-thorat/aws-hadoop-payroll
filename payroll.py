"""Submit from the repository with contract.py and spark_job.py on --py-files."""
import sys
from spark_job import SparkSession, FIELDS, read_csv, transform

if len(sys.argv) != 4:
    raise SystemExit("Expected departments CSV, new output directory and approved Parquet totals")
spark = SparkSession.builder.enableHiveSupport().appName("MonthlyPayroll").getOrCreate()
departments = read_csv(spark, sys.argv[1], ["department_id", "department"])
history = spark.table("payroll_history").select(*FIELDS, "batch_path")
employees, summary, invalid = transform(spark, history, {"departments": departments})
invalid.write.parquet(sys.argv[2] + "/rejected")
employees.selectExpr("*", "basic+hra+allowance AS gross_cents",
                     "basic+hra+allowance-pf-tax AS net_cents").write.partitionBy("period").parquet(sys.argv[2] + "/employees")
summary.write.partitionBy("period").parquet(sys.argv[2] + "/departments")
from verify_pay import verify
verify(spark, sys.argv[2], sys.argv[3])
spark.stop()
