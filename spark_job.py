"""Build a complete snapshot from immutable input history."""
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from contract import DIMS, FIELDS, KEYS, NUMBERS, normalize

ROOT = Path(__file__).resolve().parent
if not (ROOT / "silver.sql").exists():
    ROOT = Path.cwd()


def classify(*values):
    try:
        row = normalize(dict(zip(FIELDS, values)))
        return tuple(row[k] for k in FIELDS) + (None,)
    except ValueError as error:
        return (None,) * len(FIELDS) + (str(error),)


def transform(spark, raw, references):
    spark.conf.set("spark.sql.ansi.enabled", "true")
    schema = ", ".join(k + (" BIGINT" if k in NUMBERS else " STRING") for k in FIELDS)
    parse = F.udf(classify, schema + ", reason STRING")
    checked = raw.withColumn("parsed", parse(*FIELDS))
    rejects = checked.where("parsed.reason IS NOT NULL").select("*", "parsed.reason").drop("parsed")
    versions = checked.where("parsed.reason IS NULL").select("parsed.*").drop("reason").distinct()
    if not versions.take(1):
        raise ValueError("empty history")
    if versions.groupBy(*KEYS, "modified", "seq").count().where("count > 1").take(1):
        raise ValueError("conflicting version")
    versions.createOrReplaceTempView("versions")
    silver = spark.sql((ROOT / "silver.sql").read_text())
    silver.createOrReplaceTempView("silver")
    for name, (key, label) in DIMS.items():
        dim = references[name]
        invalid = dim.where(f"{key} IS NULL OR trim({key})='' OR {label} IS NULL OR trim({label})=''")
        if invalid.take(1) or dim.groupBy(key).count().where("count > 1").take(1):
            raise ValueError("invalid dimension " + name)
        source = references["accounts"] if name == "customers" else silver
        if source.join(dim, key, "left_anti").take(1):
            raise ValueError("unmatched " + key)
        dim.createOrReplaceTempView(name)
    return silver, spark.sql((ROOT / "gold.sql").read_text()), rejects


def read_csv(spark, path, names):
    # Check each header before mapping columns by position.
    frame = (spark.read.option("header", True).option("enforceSchema", False)
             .option("mode", "FAILFAST").csv(path))
    if frame.columns != names:
        raise ValueError("invalid columns")
    return frame


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--history", required=True)
    parser.add_argument("--refs", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    spark = SparkSession.builder.appName("Snapshot").getOrCreate()
    refs = {n: read_csv(spark, f"{args.refs}/{n}.csv", cols) for n, cols in DIMS.items()}
    data = read_csv(spark, args.history, FIELDS).withColumn("source_file", F.input_file_name())
    data.write.parquet(args.output + "/bronze")
    silver, gold, rejects = transform(spark, spark.read.parquet(args.output + "/bronze"), refs)
    rejects.write.parquet(args.output + "/rejected")
    silver.write.parquet(args.output + "/silver")
    gold.write.partitionBy('period').parquet(args.output + "/gold")
    if spark.read.parquet(args.output + "/gold").count() != gold.count():
        raise ValueError("incomplete report")
    print("Validated", args.output)
    spark.stop()
