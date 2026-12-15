"""Replay one immutable selection of IMERG Parquet files into Kafka Connect."""
import argparse
import hashlib
import json
import math
from pathlib import Path
import subprocess
import time

import pyarrow.parquet as pq

from src.extraction.config import Config


def events(root: Path, batch_size: int):
    """Each Phase 1 file contains exactly one interval, sorted by source name."""
    files = sorted(root.rglob("*.parquet"), key=lambda path: path.name)
    if not files:
        raise ValueError("No extracted Parquet files")
    previous = None
    for path in files:
        for batch in pq.ParquetFile(path).iter_batches(batch_size=batch_size):
            for row in batch.to_pylist():
                stamp = row["observed_at"]
                if previous and stamp < previous:
                    raise ValueError("Out-of-order observation")
                previous = stamp
                for key in ("observed_at", "extracted_at"):
                    row[key] = row[key].isoformat()
                if not math.isfinite(row["raw_rate"]):
                    row["raw_rate"] = str(row["raw_rate"]).replace("nan", "NaN").replace("inf", "Infinity")
                yield stamp, json.dumps(row, allow_nan=False, separators=(",", ":"))


def resume(records, length, digest):
    """Only append after confirming all previously written bytes match this input."""
    previous = hashlib.sha256()
    for _ in range(length):
        record = next(records, None)
        if record is None:
            raise ValueError("Replay input is shorter than the existing log")
        previous.update((record[1] + "\n").encode())
    if previous.hexdigest() != digest:
        raise ValueError("Replay history changed. Use a separate pilot volume.")
    return records


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("--config", type=Path, default=Path("configs/week.toml"))
    args = parser.parse_args()
    cfg = Config.load(args.config)
    # A named Docker volume works with both local and SSH engines.
    base = ["docker", "run", "--rm", "-i", "--network", "none",
            "-v", "rainpulse-pilot-lake:/lake", "alpine:3.22", "sh", "-ec"]
    result = subprocess.check_output(base + [
        "cd /lake; touch replay.jsonl; wc -l < replay.jsonl; sha256sum replay.jsonl"
    ], stdin=subprocess.DEVNULL, text=True)
    length, digest, _ = result.split()
    records = resume(events(args.input, cfg.batch_size), int(length), digest)
    command = base + ["cd /lake; test \"$(sha256sum replay.jsonl)\" = \"$1  replay.jsonl\"; "
                      "cat >> replay.jsonl", "replay", digest]
    count = 0
    first = None
    with subprocess.Popen(command, stdin=subprocess.PIPE) as proc:
        with proc.stdin as sink:
            for stamp, line in records:
                if first is None:
                    first, started = stamp, time.monotonic()
                delay = (stamp - first).total_seconds() / cfg.replay_speed
                remaining = started + delay - time.monotonic()
                if remaining > 0:
                    sink.flush()
                    time.sleep(remaining)
                sink.write((line + "\n").encode())
                count += 1
        if proc.wait():
            raise SystemExit("Replay failed. Check the volume and ensure only one writer runs.")
    print(json.dumps(dict(event="simulated_replay", rows=count)))


if __name__ == "__main__":
    main()
