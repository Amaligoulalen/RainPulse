"""Offline validation of the development settings."""
from dataclasses import replace
from pathlib import Path
import unittest

from src.extraction.config import Config


class ConfigTests(unittest.TestCase):
    def setUp(self):
        self.cfg = Config.load(Path("configs/dev.toml"))

    def test_small_default(self):
        self.assertEqual(self.cfg.max_granules, 1)
        self.assertEqual(self.cfg.temporal_minutes, 30)

    def test_invalid_settings(self):
        for changes in (dict(bbox=[1, 2, 0, 3]), dict(bbox=[0, -91, 1, 2]),
                        dict(batch_size=0), dict(temporal_minutes=45),
                        dict(spatial_stride=0), dict(version="06"), dict(product="unknown")):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                replace(self.cfg, **changes)
