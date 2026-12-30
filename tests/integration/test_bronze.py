import importlib.util
import tempfile
import unittest
from pathlib import Path
from zipfile import ZipFile

from src.payflow.ingestion.batch_loader import FILES, ingest


@unittest.skipUnless(importlib.util.find_spec("pyspark") and importlib.util.find_spec("deltalake"),
                     "Install bronze dependencies")
class BronzeTests(unittest.TestCase):
    def test_load_and_replay(self):
        from deltalake import DeltaTable
        from src.payflow.bronze import load, session

        spark = session()
        self.addCleanup(spark.stop)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            archive = root / "sample.zip"
            with ZipFile(archive, "w") as z:
                for name in FILES:
                    z.writestr(name, 'id,note\n001,"two\nlines"\n001,"two\nlines"\n')
            ingest(archive, root / "raw")
            snapshot = next((root / "raw").iterdir())
            output = root / "bronze"
            load(spark, snapshot, output)
            load(spark, snapshot, output)
            self.assertEqual(len(list(output.iterdir())), 9)
            dt = DeltaTable(str(output / "orders"))
            self.assertEqual(dt.version(), 0)
            rows = dt.to_pyarrow_dataset().to_table().to_pylist()
            self.assertEqual(len(rows), 2)
            self.assertEqual(rows[0], rows[1])
            self.assertEqual(rows[0]["id"], "001")
            self.assertEqual(rows[0]["note"], "two\nlines")
            self.assertEqual(len(rows[0]["_record_hash"]), 64)
            self.assertEqual(rows[0]["_source_system"], "olist")
            self.assertIsNotNone(rows[0]["_ingested_at"])
            (snapshot / sorted(FILES)[0]).write_bytes(b"damaged")
            with self.assertRaisesRegex(ValueError, "Source changed"):
                load(spark, snapshot, output)

