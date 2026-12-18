"""Retrieve a small IMERG daily subset and compare it with the half-hourly pilot."""
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from pathlib import Path
import argparse
import hashlib
import json
import math
import os
import re
import time

import requests

import pyarrow as pa
import pyarrow.parquet as pq

BASE = "https://opendap.earthdata.nasa.gov/collections/C2723754864-GES_DISC/granules/GPM_3IMERGDF.07%3A"
QUERY = ".ascii?precipitation[0][1722:1:1725][1234:1:1237]"
CACHE = Path("data/daily")


def name(day):
    return f"3B-DAY.MS.MRG.3IMERG.{day:%Y%m%d}-S000000-E235959.V07B.nc4"


def parse(day, content):
    lines = content.strip().splitlines()
    if len(lines) != 6 or lines[0] != "Dataset: " + name(day):
        raise ValueError(f"Unexpected NASA dataset for {day}")
    lats = list(map(float, lines[1].split(",")[1:]))
    if lats != [33.45, 33.55, 33.65, 33.75]:
        raise ValueError("Latitude grid mismatch")
    cells = {}
    for line in lines[2:]:
        header, *values = line.split(",")
        match = re.search(r"time=(\d+)\].*lon=([-0-9.]+)\]$", header)
        if not match or len(values) != 4 or int(match[1]) != (day - date(1980, 1, 6)).days:
            raise ValueError(f"Unexpected time or grid for {day}")
        for lat, raw in zip(lats, values):
            value = float(raw)
            if not math.isfinite(value) or value < 0:
                raise ValueError(f"Missing or invalid rainfall on {day}")
            cells[lat, float(match[2])] = value
    if set(cells) != {(lat, lon) for lat in lats for lon in [-7.75, -7.65, -7.55, -7.45]}:
        raise ValueError("Longitude grid mismatch")
    return cells


def fetch(day):
    path = CACHE / f"{day}.txt"
    if path.exists():
        return parse(day, path.read_text(encoding="utf8"))
    token = os.environ.get("EARTHDATA_TOKEN")
    if not token:
        raise ValueError("Configure Earthdata in .env")
    for attempt in range(4):
        try:
            response = requests.get(BASE + name(day) + QUERY,
                                    headers={"Authorization": "Bearer " + token}, timeout=60)
            response.raise_for_status()
            cells = parse(day, response.text)
            temp = path.with_suffix(".part")
            temp.write_text(response.text, encoding="utf8")
            temp.replace(path)
            return cells
        except requests.RequestException:
            if attempt == 3:
                raise RuntimeError(f"Earthdata request failed for {day}") from None
            time.sleep(2 ** attempt)


def prepare(start, end):
    from deltalake import DeltaTable
    from dotenv import dotenv_values
    if not os.getenv("EARTHDATA_TOKEN"):
        os.environ["EARTHDATA_TOKEN"] = dotenv_values(".env").get("EARTHDATA_TOKEN") or ""
    reference = DeltaTable("data/phase3/cube-output/precipitation_daily").to_pyarrow_table()
    known = {(r["period_start"].date(), r["latitude"], r["longitude"]): r["total_mm"]
             for r in reference.to_pylist() if r["total_mm"] is not None}
    grid = sorted({(lat, lon) for _, lat, lon in known})
    if len(grid) != 9:
        raise ValueError("Expected nine validated Casablanca pilot cells")
    CACHE.mkdir(exist_ok=True, parents=True)
    days = [start + timedelta(days=i) for i in range((end-start).days+1)]
    if len(days) < 45:
        raise ValueError("Choose at least 45 days for the 30-day feature window")
    rows, errors = [], []
    with ThreadPoolExecutor(4) as pool:
        for day, cells in zip(days, pool.map(fetch, days)):
            for lat, lon in grid:
                mm = cells[lat, lon]
                if (day, lat, lon) in known:
                    errors.append(abs(mm-known[day, lat, lon]))
                rows.append(dict(day=day, latitude=lat, longitude=lon, mm=mm, source_file=name(day)))
    if len(errors) < 63 or max(errors) > 0.001:
        raise ValueError(f"Check the January 1–7 overlap: {len(errors)} cells, max error {max(errors,default=None)}")
    out = Path("data/ml")
    out.mkdir(exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), out / "daily.parquet")
    manifest = dict(product="GPM_3IMERGDF.07 V07B", start=str(start), end=str(end),
                    rows=len(rows), overlap=len(errors), max_error_mm=max(errors),
                    sha256=hashlib.sha256((out / "daily.parquet").read_bytes()).hexdigest())
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2))
    print(manifest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", type=date.fromisoformat, default=date(2024, 1, 1))
    parser.add_argument("--end", type=date.fromisoformat, default=date(2024, 4, 9))
    args = parser.parse_args()
    prepare(args.start, args.end)
