import json
import unittest
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from src.payflow.ingestion.simulator import land


class LandingTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.day = date(2026, 1, 1)

    def test_paginated_replay(self):
        self.assertEqual(land(self.root, self.day, 501), "published")
        batch = self.root / "date=2026-01-01"
        pages = sorted(batch.glob("payments-*.json"))
        self.assertEqual(len(pages), 2)
        rows = [r for p in pages for r in json.loads(p.read_bytes())["items"]]
        self.assertEqual(len(rows), 502)
        self.assertEqual(rows[0], rows[-1])
        self.assertEqual(land(self.root, self.day, 501), "skipped")
        with self.assertRaises(ValueError):
            land(self.root, self.day, 502)
        pages[0].write_bytes(b"broken")
        with self.assertRaises(ValueError):
            land(self.root, self.day, 501)

    def test_retry(self):
        with patch("src.payflow.ingestion.simulator.urlopen", side_effect=TimeoutError):
            with self.assertRaises(TimeoutError):
                land(self.root, self.day, 1)
        self.assertEqual(list(self.root.iterdir()), [])
        self.assertEqual(land(self.root, self.day, 1), "published")
