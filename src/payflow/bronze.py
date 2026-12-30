"""Load one immutable Olist snapshot into nine local Delta tables."""
import json
from itertools import islice
from pathlib import Path

from .ingestion.batch_loader import FILES, digest
from .spark import session


def write_windows(frame, target):
    # Avoid a native Hadoop installation on Windows. Stream bounded Python batches.
    import pyarrow as pa
    from deltalake import write_deltalake
    from pyspark.sql.types import TimestampType

    schema = pa.schema([(f.name, pa.timestamp("us", tz="UTC")
                         if isinstance(f.dataType, TimestampType) else pa.string())
                        for f in frame.schema])
    rows = frame.selectExpr(*[c if c != "_ingested_at" else
                              "unix_micros(_ingested_at) AS _ingested_at"
                              for c in frame.columns]).toLocalIterator()

    def batches():
        while chunk := list(islice(rows, 10000)):
            arrays = [pa.array(values, type=field.type)
                      for values, field in zip(zip(*chunk), schema)]
            yield pa.RecordBatch.from_arrays(arrays, schema=schema)

    write_deltalake(str(target.resolve()), pa.RecordBatchReader.from_batches(schema, batches()),
                    mode="error")


def load(spark, snapshot, root):
    from deltalake import DeltaTable
    from pyspark.sql import functions as F

    meta = json.loads((snapshot / "manifest.json").read_bytes())
    batch = meta["batch_id"]
    if (snapshot.name != f"batch={batch}" or set(meta["files"]) != FILES
            or meta["source_system"] != "olist"):
        raise ValueError("Invalid snapshot manifest")
    for name in sorted(FILES):
        info = meta["files"][name]
        path = snapshot / name
        if digest(path) != info["sha256"]:
            raise ValueError(f"Source changed: {name}")
        table = path.stem.removeprefix("olist_").removesuffix("_dataset")
        target = root / table
        action = "verified"
        if not target.exists() or not any(target.iterdir()):
            raw = (spark.read.options(header=True, multiLine=True, escape='"', mode="FAILFAST")
                   .csv(path.resolve().as_posix()))
            if raw.columns != info["columns"] or raw.count() != info["rows"]:
                raise ValueError(f"Source mismatch: {name}")
            frame = raw.select("*", F.lit(name).alias("_source_file"),
                               F.to_timestamp(F.lit(meta["ingested_at"])).alias("_ingested_at"),
                               F.lit(batch).alias("_batch_id"),
                               F.lit("olist").alias("_source_system"),
                               F.sha2(F.to_json(F.struct("*")), 256).alias("_record_hash"))
            write_windows(frame.repartition(1 + info["rows"] // 50000), target)
            action = "created"
        delta = DeltaTable(str(target.resolve()))
        dataset = delta.to_pyarrow_dataset()
        import pyarrow.dataset as ds
        same = (ds.field("_batch_id") == batch) & (ds.field("_source_file") == name)
        if dataset.count_rows() != info["rows"] or dataset.count_rows(filter=same) != info["rows"]:
            raise ValueError(f"Bronze mismatch: {table}. Existing data preserved.")
        print(action, table, info["rows"], "version", delta.version(), flush=True)


def main():
    snapshots = list(Path("data/raw/olist").glob("batch=*"))
    if len(snapshots) != 1:
        raise SystemExit("Expected exactly one Olist snapshot. See README.")
    spark = session()
    try:
        load(spark, snapshots[0], Path("data/bronze/olist"))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

