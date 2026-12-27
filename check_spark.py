"""Compare the Spark output against the SQLite reference."""
import sqlite3
from pipeline import ROOT, setup, ingest
from spark_job import SparkSession, transform, read_csv, DIMS, FIELDS

spark = (SparkSession.builder.master("local[2]").appName("parity")
         .config("spark.sql.shuffle.partitions", 2).getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
try:
    db = sqlite3.connect(":memory:")
    setup(db)
    files = [ROOT / "data" / name for name in ("full.csv", "changes.csv")]
    for path in files:
        ingest(db, path)
    raw = read_csv(spark, list(map(str, files)), FIELDS)
    refs = {n: read_csv(spark, str(ROOT / "data" / (n + ".csv")), cols) for n, cols in DIMS.items()}
    silver, gold, rejects = transform(spark, raw, refs)
    for table, frame in (("silver", silver), ("gold", gold)):
        expected = sorted(db.execute("SELECT * FROM " + table))
        actual = sorted(tuple(row) for row in frame.collect())
        if actual != expected:
            raise AssertionError((table, actual, expected))
    if rejects.count() != 1:
        raise AssertionError("reject count")
    import tempfile
    with tempfile.TemporaryDirectory() as dest:
        spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        gold.write.partitionBy("period").parquet(dest + "/report")
        persisted = spark.read.parquet(dest + "/report").select(*gold.columns)
        if sorted(tuple(r) for r in persisted.collect()) != sorted(db.execute("SELECT * FROM gold")):
            raise RuntimeError("Payroll changed during partitioned Parquet round trip")
        from verify_pay import verify
        detail = silver.selectExpr("*","basic+hra+allowance AS gross_cents",
                                   "basic+hra+allowance-pf-tax AS net_cents")
        detail.write.partitionBy("period").parquet(dest + "/employees")
        gold.write.partitionBy("period").parquet(dest + "/departments")
        gold.write.parquet(dest + "/approved")
        verify(spark, dest, dest + "/approved")
        from pyspark.sql import functions as F
        # Compare the same monthly query with and without partition directories.
        gold.write.parquet(dest + "/flat")
        for path in ("flat", "departments"):
            monthly = spark.read.parquet(dest + "/" + path).filter("period='2026-01'")
            monthly.explain("formatted")
            if monthly.agg(F.sum("net_cents")).first()[0] != 8700000:
                raise AssertionError("monthly totals differ")
        import pathlib
        compact = dest + "/compact"
        spark.read.parquet(dest + "/departments").coalesce(1).write.partitionBy("period").parquet(compact)
        if spark.read.parquet(compact).count() != gold.count():
            raise AssertionError("compaction changed count")
        print("Parquet file counts", [len(list((pathlib.Path(dest) / p).rglob("*.parquet")))
                                      for p in ("departments", "compact")])
    from spark_capture import capture
    capture(spark, gold)
finally:
    spark.stop()
