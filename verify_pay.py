"""Block a Spark close until both persisted reports agree with approved totals."""
from pyspark.sql import functions as F


def verify(spark, out, approved):
    detail = spark.read.parquet(out + "/employees")
    dept = spark.read.parquet(out + "/departments")
    if not detail.take(1) or detail.groupBy("employee_id", "period").count().where("count <> 1").take(1):
        raise ValueError("missing or duplicate payslips")
    calc = detail.groupBy("period", "department_id").agg(
        F.count("*").alias("employees"), F.sum("days_paid").alias("paid_days"),
        F.sum("gross_cents").alias("gross_cents"), F.sum(F.col("pf") + F.col("tax")).alias("deductions_cents"),
        F.sum("net_cents").alias("net_cents"))
    for frame in [dept, spark.read.parquet(approved)]:
        actual = frame.select(*calc.columns)
        if calc.exceptAll(actual).take(1) or actual.exceptAll(calc).take(1):
            raise ValueError("payroll approval failed")
    # Separate marker. Only approved output folders may be consumed.
    spark.createDataFrame([(out,)], ["report"]).write.json(out + "/_approval")
