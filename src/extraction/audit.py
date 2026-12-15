"""Check full-day IMERG Parquet coverage without loading the entire archive."""
import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path

import pyarrow.parquet as pq

from .config import Config


def audit_day(directory: Path, day, cfg: Config) -> dict:
    """Check every expected centre and half-hour, including explicit missing values."""
    start = datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc)
    west, south, east, north = cfg.bbox
    def centres(low, high):
        return [i for i in range(round(low * 100) - 10, round(high * 100) + 11)
                if i % 10 == 5 and low <= i / 100 <= high][::cfg.spatial_stride]

    expected = {(x, y) for x in centres(west, east) for y in centres(south, north)}
    stamps = set()
    statuses = Counter()
    positive = 0
    for path in sorted((directory / f"date={day}").glob("*.parquet")):
        seen = set()
        stamp = None
        for batch in pq.ParquetFile(path).iter_batches(batch_size=cfg.batch_size):
            for row in batch.to_pylist():
                stamp = stamp or row["observed_at"]
                point = (round(row["longitude"] * 100), round(row["latitude"] * 100))
                if row["observed_at"] != stamp or point in seen:
                    raise ValueError(f"Duplicate centre or mixed timestamps in {path}")
                seen.add(point)
                statuses[row["status"]] += 1
                positive += (row["interval_mm"] or 0) > 0
        if seen != expected or stamp in stamps or stamp is None:
            raise ValueError(f"Unexpected grid or repeated interval in {path}")
        stamps.add(stamp)
    slots = {start + timedelta(minutes=30*i) for i in range(48)}
    return dict(date=str(day), centres=len(expected), intervals=len(stamps),
                rows=sum(statuses.values()), statuses=dict(statuses), positive=positive,
                complete=bool(expected) and stamps == slots and statuses["valid"] == len(expected)*48)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--config", type=Path, default=Path("configs/week.toml"))
    args = parser.parse_args()
    cfg = Config.load(args.config)
    day = cfg.start_date
    complete = True
    while day <= cfg.end_date:
        report = audit_day(args.directory, day, cfg)
        print(json.dumps(report))
        complete &= report["complete"]
        day += timedelta(days=1)
    if not complete:
        raise SystemExit("Incomplete coverage. Review the affected dates.")


if __name__ == "__main__":
    main()
