"""Spark entry point. Predict day D using observations through D-1."""
from pathlib import Path
import json
import math
import time

from pyspark.sql import DataFrame
from pyspark.sql import Window, functions as F
from bronze import session

OUT = Path("/tmp/results")
KEY = ["latitude", "longitude"]


def engineer(df):
    w = Window.partitionBy(*KEY).orderBy("day")
    past = w.rowsBetween(Window.unboundedPreceding, -1)
    season = F.floor((F.month("day") % 12) / 3)
    seasonal = Window.partitionBy(*KEY, "season").orderBy("day").rowsBetween(Window.unboundedPreceding, -1)
    angle = F.dayofyear("day") * (2 * math.pi / 365.25)
    df = df.withColumn("season", season).withColumn("month", F.month("day"))
    for n in (1, 2, 3, 7):
        df = df.withColumn(f"lag{n}", F.lag("mm", n).over(w))
    for n in (3, 7, 14, 30):
        df = df.withColumn(f"mean{n}", F.avg("mm").over(w.rowsBetween(-n, -1)))
    last_wet = F.max(F.when(F.col("mm") >= 1, F.col("day"))).over(past)
    recent = w.rowsBetween(-30, -1)
    return (df.withColumn("sin_day", F.sin(angle)).withColumn("cos_day", F.cos(angle))
            .withColumn("std30", F.stddev_pop("mm").over(recent))
            .withColumn("sum30", F.sum("mm").over(recent))
            .withColumn("dry_days", F.coalesce(F.datediff("day", last_wet)-1, F.count("*").over(past)))
            .withColumn("anomaly", F.col("lag1") - F.coalesce(F.avg("mm").over(seasonal), F.avg("mm").over(past)))
            .withColumn("history", F.count("*").over(past)).filter("history >= 30").drop("history"))


def delta(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save("/lake/" + name)


def check_history(data, features):
    """Audit the small pilot independently against strictly earlier observations."""
    from collections import defaultdict
    from statistics import mean, pstdev
    history = defaultdict(list)
    for r in data.orderBy("day").collect():
        history[r.latitude, r.longitude].append((r.day, r.mm))
    rows = features.collect()
    for r in rows:
        past = [(d, x) for d, x in history[r.latitude, r.longitude] if d < r.day]
        values = [x for d, x in past]
        seasonal = [x for d, x in past if d.month % 12 // 3 == r.season]
        dry = next((i for i, x in enumerate(reversed(values)) if x >= 1), len(values))
        expected = dict(dry_days=dry, sum30=sum(values[-30:]), std30=pstdev(values[-30:]),
                        anomaly=values[-1]-mean(seasonal or values))
        expected.update({f"lag{n}": values[-n] for n in (1, 2, 3, 7)})
        expected.update({f"mean{n}": mean(values[-n:]) for n in (3, 7, 14, 30)})
        for key, value in expected.items():
            if not math.isclose(r[key], value, abs_tol=1e-6):
                raise ValueError(f"Incorrect {key} on {r.day}")
    print("Audited historical features for", len(rows), "cell-days", flush=True)


def run(spark):
    OUT.mkdir()
    data = spark.read.parquet("/tmp/daily.parquet")
    dates = [r.day for r in data.select("day").distinct().orderBy("day").collect()]
    assert len(dates) >= 45 and (dates[-1]-dates[0]).days == len(dates)-1
    assert data.select("day", *KEY).distinct().count() == data.count() == 9 * len(dates)
    dates = dates[30:]
    val, test = dates[len(dates)*3//5], dates[len(dates)*4//5]
    df = engineer(data)
    cols = [c for c in df.columns if c not in ("day", "source_file", "mm")]
    df = df.withColumn("split", F.when(F.col("day") < val, "train")
                       .when(F.col("day") < test, "validation").otherwise("test")).cache()
    check_history(data, df)
    delta(df, "ml_features")
    train = df.filter("split='train'").cache()
    evaluation = df.filter("split!='train'")
    assert train.count() == 9 * (len(dates)*3//5)
    report = dict(features=cols, periods={}, models={})
    for row in df.groupBy("split").agg(F.min("day"), F.max("day"), F.count("*")).collect():
        report["periods"][row[0]] = list(row[1:])
    predictions = []

    def record(name, frame, params, start):
        scored = frame.select("day", *KEY, "split", "mm", F.lit(name).alias("model"),
                              F.col("prediction").alias("raw")).withColumn("prediction", F.greatest("raw", F.lit(0.))).cache()
        rows = [r.asDict() for r in scored.orderBy("day", *KEY).collect()]
        assert len(rows) == 9 * (len(dates)-len(dates)*3//5) and all(math.isfinite(r["raw"]) for r in rows)
        report["models"][name] = dict(params=params, seconds=time.monotonic()-start, rows=rows)
        predictions.append(scored)
        print("Scored", name, flush=True)

    start = time.monotonic()
    record("persistence", evaluation.withColumn("prediction", F.col("lag1")), {"lag": 1}, start)
    start = time.monotonic()
    means = train.groupBy(*KEY, "season").agg(F.avg("mm").alias("seasonal"))
    fallback = train.groupBy(*KEY).agg(F.avg("mm").alias("annual"))
    climate = evaluation.join(means, KEY+["season"], "left").join(fallback, KEY)
    record("climatology", climate.withColumn("prediction", F.coalesce("seasonal", "annual")),
           {"group": "cell and season, fallback to training cell mean"}, start)
    (OUT/"climatology.json").write_text(json.dumps([r.asDict() for r in means.join(fallback, KEY).collect()]))
    # Use Spark's JVM API directly so the pilot image needs no Python numeric stack.
    jvm = spark.sparkContext._jvm
    ml = jvm.org.apache.spark.ml
    array = spark.sparkContext._gateway.new_array
    inputs = array(jvm.java.lang.String, len(cols))
    for i, col in enumerate(cols):
        inputs[i] = col
    LinearRegression = ml.regression.LinearRegression
    RandomForestRegressor = ml.regression.RandomForestRegressor
    GBTRegressor = ml.regression.GBTRegressor
    for name, cls, params in [
        ("linear", LinearRegression, dict(regParam=0.1, maxIter=30, standardization=False)),
        ("forest", RandomForestRegressor, dict(numTrees=20, maxDepth=4, seed=42)),
        ("gbt", GBTRegressor, dict(maxIter=10, maxDepth=3, seed=42)),
    ]:
        start = time.monotonic()
        stages = array(ml.PipelineStage, 3)
        stages[0] = ml.feature.VectorAssembler().setInputCols(inputs).setOutputCol("vector")
        stages[1] = ml.feature.StandardScaler().setInputCol("vector").setOutputCol("features")
        estimator = cls().setLabelCol("mm")
        for key, value in params.items():
            getattr(estimator, "set" + key[0].upper() + key[1:])(value)
        stages[2] = estimator
        model = ml.Pipeline().setStages(stages).fit(train._jdf)
        record(name, DataFrame(model.transform(evaluation._jdf), spark), params, start)
        model.save(str(OUT/name))
    combined = predictions[0]
    for frame in predictions[1:]:
        combined = combined.unionByName(frame)
    delta(combined, "ml_predictions")
    (OUT/"runs.json").write_text(json.dumps(report, default=str, allow_nan=False))


if __name__ == "__main__":
    spark = session()
    try:
        run(spark)
    finally:
        spark.stop()
