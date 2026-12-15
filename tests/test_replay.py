"""Synthetic replay and coverage regression tests."""
from dataclasses import replace
from datetime import datetime, timezone, timedelta
import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from src.extraction.audit import audit_day
from src.extraction.config import Config
from src.replay import events, resume


class ReplayTests(unittest.TestCase):
    def test_prefix(self):
        digest = hashlib.sha256(b"first\n").hexdigest()
        records = iter([(1, "first"), (2, "next")])
        self.assertEqual(list(resume(records, 1, digest)), [(2, "next")])
        with self.assertRaises(ValueError):
            resume(iter([(1, "changed")]), 1, digest)
        with self.assertRaises(ValueError):
            resume(iter([]), 1, digest)

    def test_interval_order_and_coverage(self):
        cfg = replace(Config.load(Path("configs/week.toml")), bbox=[-7.8, 33.4, -7.7, 33.5])
        start = datetime(2024, 1, 1, tzinfo=timezone.utc)
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            folder = root / "date=2024-01-01"
            folder.mkdir()
            for index in reversed(range(48)):
                row = dict(latitude=33.45, longitude=-7.75, status="valid", raw_rate=0.,
                           interval_mm=0., extracted_at=start,
                           observed_at=start + timedelta(minutes=index * 30))
                pq.write_table(pa.Table.from_pylist([row]), folder / f"{index:02}.parquet")
            self.assertTrue(audit_day(root, start.date(), cfg)["complete"])
            self.assertEqual(next(events(root, 1))[0], start)
            (folder / "02.parquet").unlink()
            self.assertFalse(audit_day(root, start.date(), cfg)["complete"])
