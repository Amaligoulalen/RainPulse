"""Read small spatial slices of NASA IMERG without loading global grids."""
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from math import isfinite, isclose
from pathlib import Path

import h5py
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from .config import Config
from .download import NAME

SCHEMA = pa.schema([
    ("observation_id", pa.string()), ("product", pa.string()), ("version", pa.string()),
    ("source_file", pa.string()), ("observed_at", pa.timestamp("us", tz="UTC")),
    ("extracted_at", pa.timestamp("us", tz="UTC")), ("latitude", pa.float64()),
    ("longitude", pa.float64()), ("raw_rate", pa.float64()), ("unit", pa.string()),
    ("quality_index", pa.float64()), ("status", pa.string()), ("interval_mm", pa.float64()),
])


def accumulation(rate: float, fill: float = -9999.9) -> tuple[str, float | None]:
    """Convert a half-hour mean rate in mm/hr to depth, preserving missingness."""
    if not isfinite(rate) or isclose(rate, fill, abs_tol=0.001) or isclose(rate, -9999.9, abs_tol=0.001):
        return "missing", None
    if rate < 0:
        return "invalid", None
    return "valid", rate * 0.5


def attr(dataset: h5py.Dataset, key: str) -> str:
    """Decode scalar and singleton HDF5 text attributes."""
    value = np.asarray(dataset.attrs[key]).item()
    return (value.decode() if isinstance(value, bytes) else str(value)).strip()


def timestamp(grid: h5py.Group, expected: datetime) -> datetime:
    """Require agreement between the filename and the UTC grid time."""
    time = grid["time"]
    units = attr(time, "units").rstrip(".")
    if units != "seconds since 1980-01-06 00:00:00 UTC":
        raise ValueError(f"Unsupported time encoding: {units}")
    start = datetime(1980, 1, 6, tzinfo=timezone.utc) + timedelta(seconds=float(time[0]))
    if start != expected or start.minute not in (0, 30) or start.second:
        raise ValueError("Inconsistent granule start time")
    if "time_bnds" in grid:
        low, high = np.asarray(grid["time_bnds"]).ravel()
        if low != time[0] or high - low != 1800:
            raise ValueError("Expected a 30-minute interval")
    return start


def indices(axis: h5py.Dataset, low: float, high: float, stride: int) -> list[tuple[int, float]]:
    """Select inclusive centres, rounding away float32 coordinate noise."""
    values = np.round(axis[:].astype(float), 4)
    if not np.isfinite(values).all() or not np.all(np.diff(values) > 0):
        raise ValueError("Invalid coordinate axis")
    return [(i, float(v)) for i, v in enumerate(values) if low <= v <= high][::stride]


def extract(source: Path, cfg: Config, root: Path) -> tuple[Path, int]:
    """Write one atomic Parquet file per source and spatial selection."""
    match = NAME.fullmatch(source.name)
    if not match:
        raise ValueError("Expected an original IMERG Final V07 HDF5 filename")
    expected = datetime.strptime(match[1], "%Y%m%d-S%H%M%S").replace(tzinfo=timezone.utc)
    version = match[2]
    selection = sha256(str((cfg.bbox, cfg.spatial_stride)).encode()).hexdigest()[:12]
    output = root / selection / f"date={expected.date()}" / (source.stem + ".parquet")
    part = output.with_suffix(".part")
    now = datetime.now(timezone.utc)
    with h5py.File(source, "r") as file:
        grid = file["Grid"]
        start = timestamp(grid, expected)
        rate = grid["precipitation"]
        quality = grid.get("precipitationQualityIndex")
        unit = attr(rate, "units" if "units" in rate.attrs else "Units")
        if unit != "mm/hr" or rate.shape != (1, len(grid["lon"]), len(grid["lat"])):
            raise ValueError("Unexpected precipitation units or dimensions")
        if quality is not None and quality.shape != rate.shape:
            raise ValueError("Inconsistent quality grid")
        fill = float(attr(rate, "_FillValue")) if "_FillValue" in rate.attrs else -9999.9
        west, south, east, north = cfg.bbox
        xs = indices(grid["lon"], west, east, cfg.spatial_stride)
        ys = indices(grid["lat"], south, north, cfg.spatial_stride)
        if not xs or not ys:
            raise ValueError("No grid centres inside bounding box")
        output.parent.mkdir(parents=True, exist_ok=True)
        rows = []
        try:
            with pq.ParquetWriter(part, SCHEMA, compression="snappy") as writer:
                lat_slice = slice(ys[0][0], ys[-1][0] + 1, cfg.spatial_stride)
                for i, lon in xs:
                    rates = rate[0, i, lat_slice]
                    scores = quality[0, i, lat_slice] if quality is not None else None
                    for j, (_, lat) in enumerate(ys):
                        raw = float(rates[j])
                        status, depth = accumulation(raw, fill)
                        score = float(scores[j]) if scores is not None else None
                        if score is not None and not 0 <= score <= 1:
                            score = None
                        key = f"{cfg.product}|{version}|{start.isoformat()}|{lat:.4f}|{lon:.4f}"
                        rows.append(dict(observation_id=sha256(key.encode()).hexdigest(),
                                         product=cfg.product, version=version, source_file=source.name,
                                         observed_at=start, extracted_at=now, latitude=lat, longitude=lon,
                                         raw_rate=raw, unit=unit, quality_index=score,
                                         status=status, interval_mm=depth))
                        if len(rows) == cfg.batch_size:
                            writer.write_table(pa.Table.from_pylist(rows, schema=SCHEMA))
                            rows.clear()
                if rows:
                    writer.write_table(pa.Table.from_pylist(rows, schema=SCHEMA))
            part.replace(output)
        finally:
            part.unlink(missing_ok=True)
    return output, len(xs) * len(ys)
