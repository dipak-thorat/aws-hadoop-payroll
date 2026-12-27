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
    from spark_capture import capture
    capture(spark, gold)
finally:
    spark.stop()
