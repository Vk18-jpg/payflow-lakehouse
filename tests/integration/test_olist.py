import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from src.payflow.ingestion.batch_loader import FILES, ingest


class SnapshotTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "raw"
        self.archive = Path(tmp.name) / "olist.zip"

    def write_archive(self, names):
        with ZipFile(self.archive, "w") as archive:
            for name in names:
                archive.writestr(name, "id,name\n1,example\n")

    def test_replay_and_damage(self):
        self.write_archive(FILES)
        self.assertTrue(ingest(self.archive, self.root).startswith("published"))
        self.assertTrue(ingest(self.archive, self.root).startswith("skipped"))
        next(self.root.glob("*/*.csv")).write_bytes(b"damaged")
        with self.assertRaises(ValueError):
            ingest(self.archive, self.root)

    def test_incomplete_archive(self):
        self.write_archive(sorted(FILES)[1:])
        with self.assertRaises(ValueError):
            ingest(self.archive, self.root)
        self.assertEqual(list(self.root.iterdir()), [])
