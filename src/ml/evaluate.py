"""Evaluate the retrospective experiment, weighting each cell-day equally."""
import json
from math import sqrt
from pathlib import Path
from statistics import mean
import sys


def metrics(rows):
    errors = [r["prediction"] - r["mm"] for r in rows]
    avg = mean(r["mm"] for r in rows)
    sst = sum((r["mm"]-avg)**2 for r in rows)
    sse = sum(e**2 for e in errors)
    result = dict(count=len(rows), zeros=sum(r["mm"] == 0 for r in rows),
                  rmse=sqrt(sse/len(rows)), mae=mean(map(abs, errors)),
                  bias=mean(errors), r2=1-sse/sst if sst else None)
    for label, threshold in [("wet", 1), ("heavy", 20)]:
        subset = [r for r in rows if r["mm"] >= threshold]
        result[label+"_count"] = len(subset)
        result[label+"_mae"] = mean(abs(r["mm"]-r["prediction"]) for r in subset) if subset else None
        result[label+"_hits"] = sum(r["prediction"] >= threshold for r in subset)
    return result


def score(m):
    return mean(m[key] for key in ("mae", "wet_mae", "heavy_mae") if m[key] is not None)


def evaluate(models):
    results = {}
    for name, model in models.items():
        results[name] = {part: metrics([r for r in model["rows"] if r["split"] == part])
                         for part in ("validation", "test")}
    best = min(results, key=lambda n: score(results[n]["validation"]))
    return dict(selected=best, metrics=results)


if __name__ == "__main__":
    root = Path(sys.argv[1])
    output = evaluate(json.loads((root/"runs.json").read_text())["models"])
    (root/"metrics.json").write_text(json.dumps(output, indent=2, allow_nan=False))
    print("Selected on validation", output["selected"])
