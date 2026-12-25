"""Sample the pilot with the host Docker CLI. No container gets Docker socket access."""
import json
from pathlib import Path
import time
from datetime import datetime, timezone
import re

PANELS = [
    ("Processed Bronze records", "rainpulse_bronze"),
    ("Accepted Silver records", "rainpulse_silver"),
    ("Quarantined records", "rainpulse_quarantine"),
    ("Quality stage failed", "rainpulse_quality_failed"),
    ("Last pipeline failed", "rainpulse_pipeline_failed"),
    ("Spark stage wall time (s)", "rainpulse_stage_seconds"),
    ("Kafka input (rows/s)", "rainpulse_kafka_input_rate"),
    ("Consumer offset lag", "rainpulse_consumer_lag"),
    ("Micro-batch latency (ms)", "rainpulse_batch_ms"),
    ("Archive age (days)", "(time()-rainpulse_data_timestamp_seconds)/86400"),
    ("Container CPU (%)", "rainpulse_cpu_percent"),
    ("Container memory (MiB)", "rainpulse_memory_mib"),
    ("Collector age (s)", "time()-rainpulse_sample_timestamp_seconds"),
]


def provision(directory):
    directory.mkdir(parents=True, exist_ok=True)
    (directory/"source.yml").write_text("""apiVersion: 1
datasources:
  - name: RainPulse
    uid: rainpulse
    type: prometheus
    access: proxy
    url: http://prometheus:9090
    isDefault: true
""")
    (directory/"provider.yml").write_text("""apiVersion: 1
providers:
  - name: RainPulse
    type: file
    options:
      path: /tmp/rainpulse
""")
    panels = [dict(id=i+1, title=title, type="timeseries", datasource={"uid": "rainpulse", "type": "prometheus"},
                   targets=[dict(expr=expr, refId="A")],
                   gridPos=dict(x=(i%2)*12, y=(i//2)*8, w=12, h=8))
              for i, (title, expr) in enumerate(PANELS)]
    (directory/"dashboard.json").write_text(json.dumps(dict(uid="rainpulse", title="RainPulse | Operations",
                                                         schemaVersion=39, refresh="30s", panels=panels)))


def fresh_progress(progress, started, sampled):
    """A restarted container keeps its old progress file until Spark reports."""
    try:
        timestamp = datetime.fromisoformat(progress["timestamp"].replace("Z", "+00:00")).timestamp()
        start = datetime.fromisoformat(started.strip().replace("Z", "+00:00")).timestamp()
    except (KeyError, ValueError, TypeError, AttributeError):
        return None
    # Allow three 30-second triggers before dropping a stalled reader.
    if start <= timestamp and 0 <= sampled - timestamp <= 90:
        return progress
    return None


def render(quality, manifest, state, stats, stream=None, sampled=None):
    values = dict(bronze=quality["bronze"], silver=quality["silver"],
                  quarantine=sum(quality["quarantine"].values()),
                  sample_timestamp_seconds=time.time() if sampled is None else sampled,
                  data_timestamp_seconds=datetime.fromisoformat(manifest["end"]).replace(tzinfo=timezone.utc).timestamp())
    for k in ("pipeline_failed", "quality_failed"):
        if k in state:
            values[k] = state[k]
    for stage, seconds in state.get("durations", {}).items():
        if stage in ("bronze", "quality_silver_gold_cube", "features_training_predictions"):
            values[f'stage_seconds{{stage="{stage}"}}'] = seconds
    for r in stats:
        name = r["Name"]
        if not re.fullmatch("rainpulse[-_a-zA-Z0-9.]+", name):
            continue
        label = '{container="'+name+'"}'
        values["cpu_percent"+label] = float(r["CPUPerc"].rstrip("%"))
        mem = re.match(r"([0-9.]+)([KMGT]?i?B)", r["MemUsage"])
        if mem:
            values["memory_mib"+label] = float(mem[1])*1024**("BKMGT".index(mem[2][0])-2)
    if stream:
        values.update(kafka_input_rate=stream["inputRowsPerSecond"],
                      batch_ms=stream["durationMs"]["triggerExecution"])
        lag = stream["sources"][0].get("metrics", {}).get("maxOffsetsBehindLatest")
        if lag is not None:
            values["consumer_lag"] = float(lag)
    return "".join(f"rainpulse_{key} {val}\n" for key, val in values.items())
