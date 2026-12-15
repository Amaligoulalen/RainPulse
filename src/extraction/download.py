"""Discover public NASA metadata and stream authenticated granules to disk."""
from collections import Counter
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Iterator
from urllib.parse import urlsplit
import re

import h5py
import requests

from .config import Config

CMR = "https://cmr.earthdata.nasa.gov/search/granules.json"
HOST = "data.gesdisc.earthdata.nasa.gov"
NAME = re.compile(r"3B-HHR\.MS\.MRG\.3IMERG\.(\d{8}-S\d{6})-E\d{6}\.\d{4}\.(V07[A-Z])\.HDF5")


def filename(url: str) -> str:
    """Restrict token-bearing requests to the GES DISC HTTPS data host."""
    parts = urlsplit(url)
    name = parts.path.split("/")[-1]
    if parts.scheme != "https" or parts.netloc != HOST or not NAME.fullmatch(name):
        raise ValueError("Unexpected IMERG download URL")
    return name


def discover(cfg: Config) -> Iterator[str]:
    """Query one UTC day at a time, including only starts within that day."""
    day = cfg.start_date
    count = 0
    while day <= cfg.end_date:
        params = dict(short_name=cfg.product, version=cfg.version, page_size=100,
                      temporal=f"{day}T00:00:00Z,{day}T23:59:59Z")
        response = requests.get(CMR, params=params, timeout=45)
        response.raise_for_status()
        urls = set()
        for entry in response.json()["feed"]["entry"]:
            url = next((link["href"] for link in entry["links"]
                        if link.get("href", "").startswith(f"https://{HOST}/")
                        and link["href"].endswith(".HDF5")), None)
            if not url:
                raise ValueError("CMR granule lacks a GES DISC HDF5 link")
            stamp = datetime.strptime(NAME.fullmatch(filename(url))[1], "%Y%m%d-S%H%M%S")
            minutes = (day - cfg.start_date).days * 1440 + stamp.hour * 60 + stamp.minute
            if stamp.date() == day and minutes % cfg.temporal_minutes == 0:
                urls.add(url)
        for url in sorted(urls):
            yield url
            count += 1
            if count == cfg.max_granules:
                return
        day += timedelta(days=1)


def coverage(cfg: Config) -> Iterator[dict]:
    """Audit all native UTC starts per day independently of download limits."""
    day = cfg.start_date
    while day <= cfg.end_date:
        full_day = replace(cfg, start_date=day, end_date=day, temporal_minutes=30,
                           max_granules=0)
        starts = Counter()
        revisions = set()
        for url in discover(full_day):
            match = NAME.fullmatch(filename(url))
            starts[match[1][-6:]] += 1
            revisions.add(match[2])
        expected = {f"{hour:02d}{minute:02d}00" for hour in range(24) for minute in (0, 30)}
        yield dict(event="catalogue_coverage", date=str(day), expected=48,
                   available=len(expected.intersection(starts)), revisions=sorted(revisions),
                   missing=sorted(expected.difference(starts)),
                   unexpected=sorted(starts.keys() - expected),
                   duplicates=sorted(key for key, n in starts.items() if n > 1))
        day += timedelta(days=1)


def verify_container(path: Path) -> None:
    """Reject login pages, truncated HDF5 headers and unrelated files."""
    try:
        with h5py.File(path, "r") as source:
            for key in ("time", "lon", "lat", "precipitation"):
                if not isinstance(source.get(f"Grid/{key}"), h5py.Dataset):
                    raise ValueError(f"Missing HDF5 field Grid/{key}")
    except OSError as exc:
        raise ValueError("Unreadable HDF5. Check cached file, Earthdata token and access.") from exc


def download(url: str, token: str, root: Path) -> Path:
    """Cache complete HDF5 responses only. Never log credentials or redirect URLs."""
    path = root / filename(url)
    if path.exists():
        verify_container(path)
        return path
    if not token.strip():
        raise ValueError("Set EARTHDATA_TOKEN in .env before downloading")
    root.mkdir(parents=True, exist_ok=True)
    part = path.with_suffix(".part")
    try:
        with requests.get(url, headers={"Authorization": f"Bearer {token}"},
                          stream=True, timeout=(15, 120)) as response:
            if response.status_code != 200:
                raise RuntimeError(f"GES DISC returned HTTP {response.status_code}")
            with part.open("wb") as out:
                for chunk in response.iter_content(1024 * 1024):
                    out.write(chunk)
        verify_container(part)
        part.replace(path)
    finally:
        part.unlink(missing_ok=True)
    return path
