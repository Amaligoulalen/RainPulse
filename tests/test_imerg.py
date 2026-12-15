"""Synthetic arrays for software tests only. No scientific observations."""
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import h5py
import numpy as np
import pyarrow.parquet as pq

from src.extraction.config import Config
from src.extraction.download import coverage, discover, download, filename, HOST
from src.extraction.extract import accumulation, extract, SCHEMA

FILE = "3B-HHR.MS.MRG.3IMERG.20240101-S000000-E002959.0000.V07B.HDF5"
URL = f"https://{HOST}/data/{FILE}"


class ImergTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.cfg = replace(Config.load(Path("configs/dev.toml")), batch_size=2)
        self.path = self.root / FILE
        with h5py.File(self.path, "w") as file:
            grid = file.create_group("Grid")
            grid["lon"] = [-7.85, -7.75, -7.65]
            grid["lat"] = [33.45, 33.55]
            t = int((np.datetime64("2024-01-01") - np.datetime64("1980-01-06")) / np.timedelta64(1, "s"))
            grid["time"] = [t]
            grid["time"].attrs["units"] = b"seconds since 1980-01-06 00:00:00 UTC"
            grid["time_bnds"] = [[t, t + 1800]]
            grid["precipitation"] = np.array([[[1, 2], [0, 4], [-9999.9, -2]]], dtype="f4")
            grid["precipitation"].attrs["units"] = "mm/hr"
            grid["precipitation"].attrs["_FillValue"] = np.float32(-9999.9)
            grid["precipitationQualityIndex"] = [[[1, 1], [0.5, -9999.9], [1, 1]]]

    def test_conversion(self):
        self.assertEqual(accumulation(6), ("valid", 3))
        self.assertEqual(accumulation(0), ("valid", 0))
        self.assertEqual(accumulation(float("nan")), ("missing", None))
        self.assertEqual(accumulation(-1), ("invalid", None))

    def test_subset_and_repeat(self):
        path, count = extract(self.path, self.cfg, self.root)
        self.assertEqual(count, 4)
        table = pq.ParquetFile(path).read()
        self.assertEqual(table.schema, SCHEMA)
        self.assertEqual(table["interval_mm"].to_pylist(), [0, 2, None, None])
        self.assertEqual(table["status"].to_pylist(), ["valid", "valid", "missing", "invalid"])
        self.assertEqual(table["quality_index"].to_pylist(), [0.5, None, 1, 1])
        self.assertEqual(table["longitude"][0].as_py(), -7.75)
        self.assertEqual(len(set(table["observation_id"].to_pylist())), 4)
        extract(self.path, self.cfg, self.root)
        self.assertEqual(pq.ParquetFile(path).read()["observation_id"], table["observation_id"])

    def test_stride(self):
        self.assertEqual(extract(self.path, replace(self.cfg, spatial_stride=2), self.root)[1], 1)

    def test_bad_time(self):
        with h5py.File(self.path, "a") as file:
            file["Grid/time"][0] += 60
        with self.assertRaisesRegex(ValueError, "start time"):
            extract(self.path, self.cfg, self.root)

    def test_bad_unit(self):
        with h5py.File(self.path, "a") as file:
            file["Grid/precipitation"].attrs["units"] = "mm/day"
        with self.assertRaisesRegex(ValueError, "units"):
            extract(self.path, self.cfg, self.root)

    def test_access_guards(self):
        with self.assertRaises(ValueError):
            filename(URL.replace(HOST, "example.com"))
        with self.assertRaisesRegex(ValueError, "TOKEN"):
            download(URL, "", self.root / "raw")

    @patch("src.extraction.download.requests.get")
    def test_download_then_offline_cache(self, get):
        response = get.return_value.__enter__.return_value
        response.status_code = 200
        response.iter_content.return_value = [self.path.read_bytes()]
        raw = self.root / "raw"
        cached = download(URL, "test-only", raw)
        self.assertEqual(download(URL, "", raw), cached)
        get.assert_called_once()
        self.assertEqual(extract(cached, self.cfg, self.root)[1], 4)

    def test_corrupt_cache_preserved(self):
        self.path.write_bytes(b"\x89HDF\r\n\x1a\n")
        with self.assertRaisesRegex(ValueError, "HDF5"):
            download(URL, "", self.root)
        self.assertEqual(self.path.stat().st_size, 8)

    def test_public_sample_checksum(self):
        from src.extraction.smoke import check_sample
        with self.assertRaisesRegex(ValueError, "checksum"):
            check_sample(self.path.read_bytes())

    @patch("src.extraction.download.requests.get")
    def test_catalogue_coverage_counts_distinct_slots(self, get):
        urls = [URL, URL.replace("V07B", "V07A"), URL.replace("S000000", "S003000")]
        get.return_value.json.return_value = {"feed": {"entry": [
            {"links": [{"href": url}]} for url in urls]}}
        report = next(coverage(self.cfg))
        self.assertEqual(report["available"], 2)
        self.assertEqual(report["duplicates"], ["000000"])
        self.assertEqual(len(report["missing"]), 46)
        self.assertEqual(report["revisions"], ["V07A", "V07B"])

    @patch("src.extraction.download.requests.get")
    def test_temporal_sampling(self, get):
        urls = [URL.replace("S000000", "S003000"), URL]
        get.return_value.json.return_value = {"feed": {"entry": [
            {"links": [{"href": url}]} for url in urls]}}
        self.assertEqual(list(discover(replace(self.cfg, temporal_minutes=60, max_granules=0))), [URL])

    @patch("src.extraction.download.requests.get")
    def test_reject_login_page(self, get):
        response = get.return_value.__enter__.return_value
        response.status_code = 200
        response.iter_content.return_value = [b"<html>login</html>"]
        raw = self.root / "raw"
        with self.assertRaisesRegex(ValueError, "HDF5"):
            download(URL, "test-only", raw)
        self.assertEqual(list(raw.iterdir()), [])
