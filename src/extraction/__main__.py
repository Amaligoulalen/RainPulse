"""Command-line interface for Phase 1."""
import argparse
import json
import os
from pathlib import Path

from dotenv import load_dotenv
import requests

from .config import Config
from .download import coverage, discover, download


def main() -> None:
    """Run public discovery, authenticated acquisition or offline extraction."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["discover", "coverage", "fetch", "extract"])
    parser.add_argument("--config", type=Path, default=Path("configs/dev.toml"))
    parser.add_argument("--file", type=Path)
    parser.add_argument("--data", type=Path, default=Path("data"))
    args = parser.parse_args()
    if (args.action == "extract") != bool(args.file):
        parser.error("--file is required only for extract")
    cfg = Config.load(args.config)
    load_dotenv(".env")
    if args.action == "coverage":
        for report in coverage(cfg):
            print(json.dumps(report))
        return

    def process(path: Path) -> None:
        from .extract import extract

        output, count = extract(path, cfg, args.data / "samples")
        print(json.dumps(dict(event="extracted", rows=count, output=str(output))))

    if args.file:
        process(args.file)
        return
    found = False
    for url in discover(cfg):
        found = True
        print(json.dumps(dict(event="discovered", url=url)))
        if args.action == "fetch":
            process(download(url, os.getenv("EARTHDATA_TOKEN", ""), args.data / "raw"))
    if not found:
        raise ValueError("No matching granules in CMR")


if __name__ == "__main__":
    try:
        main()
    except requests.RequestException as exc:
        raise SystemExit(f"Network failure ({type(exc).__name__}). Check connection and access.") from None
    except (ValueError, RuntimeError, OSError, KeyError) as exc:
        raise SystemExit(str(exc)) from None
