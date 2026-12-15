"""Exercise real HDF5 decoding without credentials or research output."""
import argparse
from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq
import requests

from .config import Config
from .extract import SCHEMA, extract

NAME = "3B-HHR.MS.MRG.3IMERG.20000601-S000000-E002959.0000.V07A.HDF5"
URL = "https://raw.githubusercontent.com/ghiggi/gpm_api_test_data/main/granules/cut/RS/V7/IMERG-FR/" + NAME
DIGEST = "0aa673c4153596ec39574328fd142bda3f50952459ae8063fdef35d320f52ebb"


def check_sample(content: bytes) -> dict:
    """Verify a fixed Antarctic test cutout, kept outside the Morocco dataset."""
    if sha256(content).hexdigest() != DIGEST:
        raise ValueError("Unexpected sample checksum")
    cfg = replace(Config.load(Path("configs/dev.toml")), bbox=[-180, -90, -179, -89],
                  spatial_stride=1, batch_size=32)
    with TemporaryDirectory() as temp:
        source = Path(temp) / NAME
        source.write_bytes(content)
        output, count = extract(source, cfg, Path(temp))
        table = pq.ParquetFile(output).read()
        if count != 100 or table.num_rows != count or table.schema != SCHEMA:
            raise ValueError("Sample shape or schema mismatch")
        if len(set(table["observation_id"].to_pylist())) != count:
            raise ValueError("Duplicate sample observations")
        missing = table["status"].to_pylist().count("missing")
        depths = table["interval_mm"]
        if missing != 30 or depths.null_count != missing or depths.to_pylist().count(0) != 70:
            raise ValueError("Unexpected missing-value conversion")
        return dict(event="format_check", region="Antarctica", rows=count, missing=missing)


def main() -> None:
    """Accept a local copy for offline checks or fetch the public test asset."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--file", type=Path)
    args = parser.parse_args()
    cached = Path("data/fixtures/public-v07a.HDF5")
    if args.file or cached.exists():
        content = (args.file or cached).read_bytes()
    else:
        try:
            response = requests.get(URL, timeout=(15, 120))
            response.raise_for_status()
            content = response.content
        except requests.RequestException as exc:
            raise SystemExit("Sample unavailable. Retry or supply --file with the verified cutout.") from exc
    print(json.dumps(check_sample(content)))


if __name__ == "__main__":
    main()
