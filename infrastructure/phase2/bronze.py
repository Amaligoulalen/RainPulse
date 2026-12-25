"""Phase 2 Spark entry point for a single isolated IMERG experiment."""
import argparse
import json
from pyspark.sql import SparkSession, functions as F

ROOT = "/lake/"
TOPIC = "rainpulse.imerg"


def session():
    """One local executor thread for the pilot VM."""
    spark = (SparkSession.builder.appName("RainPulse Bronze")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "1")
             .config("spark.default.parallelism", "1")
             .config("spark.sql.codegen.factoryMode", "NO_CODEGEN")
             .config("spark.databricks.delta.snapshotPartitions", "1")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def bronze(frame, mode):
    """Retain provenance and all rows, including invalid measurements."""
    return (frame.withColumn("ingestion_mode", F.lit(mode))
            .withColumn("ingested_at", F.current_timestamp())
            .withColumn("event_date", F.to_date("observed_at")))


def consume(spark, schema, continuous):
    """Parse the Connect string payload while retaining its original representation."""
    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", "broker:9092")
              .option("subscribe", TOPIC).option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", 10000).load())
    parsed = (source.selectExpr("CAST(value AS STRING) AS raw_json", "topic", "partition", "offset")
              .withColumn("record", F.from_json("raw_json", schema))
              .select("record.*", "raw_json", "topic", "partition", "offset"))
    writer = (bronze(parsed, "streaming").writeStream.format("delta")
              .partitionBy("event_date").option("checkpointLocation", ROOT + "checkpoints/kafka"))
    if continuous:
        writer = writer.trigger(processingTime="30 seconds")
    else:
        writer = writer.trigger(availableNow=True)
    query = writer.start(ROOT + "bronze/streaming")
    if not continuous:
        query.awaitTermination()
        return
    from pathlib import Path
    while not query.awaitTermination(10):
        Path("/tmp/heartbeat").touch()
        progress = query.lastProgress
        if progress and "triggerExecution" in progress.get("durationMs", {}):
            temp = Path("/tmp/progress.tmp")
            temp.write_text(json.dumps(progress))
            temp.replace("/tmp/progress.json")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["batch", "stream", "continuous", "verify"])
    mode = parser.parse_args().mode
    spark = session()
    try:
        source = spark.read.option("recursiveFileLookup", "true").parquet(ROOT + "input")
        if mode == "batch":
            (bronze(source, "batch").write.format("delta").mode("overwrite")
             .partitionBy("event_date").save(ROOT + "bronze/batch"))
        elif mode == "verify":
            for path in ["batch", "streaming"]:
                stored = spark.read.format("delta").load(ROOT + "bronze/" + path).select(*source.columns)
                if source.exceptAll(stored).take(1) or stored.exceptAll(source).take(1):
                    raise ValueError("Bronze differs from source: " + path)
                print(json.dumps(dict(mode=path, verified_rows=stored.count())))
        else:
            consume(spark, source.schema, mode == "continuous")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
