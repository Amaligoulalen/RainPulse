"""Build a transaction from verified local archives. No network or credentials here."""
from collections import defaultdict
import csv
from datetime import timedelta
import hashlib
from io import StringIO
import json
import math
from pathlib import Path
from statistics import mean

import pyarrow.parquet as pq
from deltalake import DeltaTable

ML = Path("data/ml")


def latest():
    return max(ML.glob("run-*/metrics.json"), key=lambda p: p.stat().st_mtime_ns).parent


def read(path):
    return json.loads(path.read_text(encoding="utf8"))


def snapshot():
    root = latest()
    manifest = read(root/"manifest.json")
    file = ML/"daily.parquet"
    if hashlib.sha256(file.read_bytes()).hexdigest() != manifest["sha256"]:
        raise ValueError("The latest model and daily input differ")
    gold = DeltaTable("data/phase3/cube-output/precipitation_daily").to_pyarrow_table().to_pylist()
    key = lambda r: (r["latitude"], r["longitude"])
    regions = {key(r): r["region"] for r in gold}
    overlap = {(key(r), r["period_start"].date()): r["total_mm"] for r in gold}
    results = read(root/"metrics.json")
    runs = read(root/"runs.json")
    selected = results["selected"]
    forecasts = {(key(r), r["day"]): r for r in runs["models"][selected]["rows"]}
    history = defaultdict(list)
    dry = defaultdict(int)
    daily = []
    for r in sorted(pq.read_table(file).to_pylist(), key=lambda x: x["day"]):
        cell, day, mm = key(r), r["day"], r["mm"]
        if not math.isfinite(mm) or mm < 0:
            raise ValueError("Invalid rainfall")
        prior = history[cell]
        if prior and day-prior[-1][0] != timedelta(days=1):
            raise ValueError("Non-contiguous observations")
        source = "IMERG daily"
        if (cell, day) in overlap:
            total = overlap.pop((cell, day))
            if total is None or abs(total-mm) > .001:
                raise ValueError("Incomplete or inconsistent Gold total")
            source = "Gold verified"
            mm = total
        pred = forecasts.pop((cell, str(day)), None)
        if pred and abs(pred["mm"]-mm) > .001:
            raise ValueError("Label mismatch")
        dry[cell] = dry[cell]+1 if mm < 1 else 0
        seasonal = [x for d, x in prior if d.month % 12 // 3 == day.month % 12 // 3]
        anomaly = mm-mean(seasonal) if seasonal else None
        severity = "heavy" if mm >= 20 else "wet" if mm >= 1 else "dry"
        daily.append([day, regions[cell], *cell, mm, severity, dry[cell], anomaly, source,
                      selected, pred and pred["split"], pred and pred["prediction"]])
        prior.append((day, mm))
    if (overlap or forecasts or len(gold) != 63 or len(history) != 9 or
            len(daily) != manifest["rows"] or len(daily) != 900 or
            any(len(h) != 100 for h in history.values()) or
            sum(r[-1] is not None for r in daily) != 252):
        raise ValueError("Unexpected pilot coverage")
    metrics = [[name, split, *[m[k] for k in ["count", "rmse", "mae", "r2", "bias",
                                               "wet_mae", "heavy_mae", "wet_hits", "heavy_hits"]]]
               for name, parts in results["metrics"].items() for split, m in parts.items()]
    if len(metrics) != 10:
        raise ValueError("Missing model scores")
    return daily, metrics, manifest


def transaction(daily, metrics):
    buf = StringIO()
    buf.write(Path("infrastructure/phase5/schema.sql").read_text())
    for table, rows in [("daily", daily), ("scores", metrics)]:
        buf.write(f"\nCOPY pulse.{table} FROM STDIN WITH (FORMAT csv);\n")
        csv.writer(buf, lineterminator="\n").writerows(rows)
        buf.write("\\.\n")
    buf.write("COMMIT;\nSELECT count(*), count(predicted_mm) FROM pulse.daily;\n")
    return buf.getvalue()
