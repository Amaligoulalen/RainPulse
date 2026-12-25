"""Read-only local checks after a complete serial pilot run."""
import json
import math
import os
from pathlib import Path
import subprocess

from pilot import OUT, HERE, execute, read
from publish import snapshot, latest


def check(ok, message):
    if not ok:
        raise ValueError(message)


def verify():
    rows, scores, manifest = snapshot()
    report = read(OUT/"report.json")
    state = read(OUT/"state.json")
    check(state.get("pipeline_failed") == 0 and state.get("quality_failed") == 0,
          "Run the local workflow to completion")
    check(report["manifest"] == manifest and report["model_run"] == latest().name, "Outdated publication")
    check(report["evaluation"] == read(latest()/"metrics.json"), "Outdated model scores")
    check(report["quality"] == read(Path("data/phase3/quality.json")), "Outdated quality counts")
    html = (OUT/"RainPulse.html").read_text(encoding="utf8")
    payload = json.dumps([rows, scores], default=str, allow_nan=False).replace("<", "\\u003c")
    check(html == (HERE/"preview.html").read_text(encoding="utf8").replace("__SNAPSHOT__", payload),
          "Regenerate the preview")
    env = os.environ.copy()
    secret = dict(line.split("=", 1) for line in (OUT/".env").read_text().splitlines() if "=" in line)
    env["PGPASSWORD"] = secret["RP_READER"]
    sql = """SELECT count(*),count(predicted_mm),sum(actual_mm),sum(predicted_mm),
        count(*) FILTER (WHERE severity='heavy'),(SELECT count(*) FROM pulse.scores),
        (SELECT count(complete_mm) FROM pulse.periods WHERE period='month'),
        (SELECT count(complete_mm) FROM pulse.periods WHERE period='year'),
        has_table_privilege(current_user,'pulse.daily','UPDATE') FROM pulse.daily"""
    result = subprocess.run([env.get("RP_PSQL", r"E:\Program Files\PostgreSQL18\bin\psql.exe"),
                             "-X", "-w", "-At", "-h", "127.0.0.1", "-p", "55439", "-d", "rainpulse",
                             "-U", "pulse_reader", "-c", sql], env=env, check=True, text=True, capture_output=True)
    count, preds, actual, predicted, heavy, models, months, years, writable = result.stdout.strip().split("|")
    check((count, preds, heavy, models, months, years, writable) == ("900","252","18","10","27","0","f"),
          "PostgreSQL coverage or permissions changed")
    check(math.isclose(float(actual), sum(r[4] for r in rows)), "Rainfall totals differ")
    check(math.isclose(float(predicted), sum(r[11] or 0 for r in rows)), "Prediction totals differ")
    response = execute("exporter", "python", "-c",
                       "import urllib.request;print(urllib.request.urlopen('http://localhost:9101/snapshot.txt',timeout=5).read().decode())",
                       capture_output=True)
    metrics = dict(line.split() for line in response.stdout.splitlines() if line)
    for name in ("bronze", "silver"):
        check(int(metrics["rainpulse_"+name]) == report["quality"][name], "Incorrect monitoring counts")
    check(int(metrics["rainpulse_quarantine"]) == sum(report["quality"]["quarantine"].values()),
          "Incorrect quarantine count")
    check(metrics.get("rainpulse_pipeline_failed") == "0", "Stale exporter snapshot")
    for name in ("bronze", "quality_silver_gold_cube", "features_training_predictions"):
        check(float(metrics['rainpulse_stage_seconds{stage="'+name+'"}']) == state["durations"][name],
              "Exporter stage durations are stale")
    print("Verified archive, model scores, preview, PostgreSQL totals, read-only permissions and Docker metrics.")


if __name__ == "__main__":
    verify()
