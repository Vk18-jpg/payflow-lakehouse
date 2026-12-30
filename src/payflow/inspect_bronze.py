"""Read initial, unpartitioned Bronze snapshots through Spark on Windows."""
from pathlib import Path

from .spark import session


def read_snapshot(spark, path, version=None):
    from deltalake import DeltaTable
    table = DeltaTable(str(path.resolve()), version=version)
    if table.metadata().partition_columns or table.protocol().min_reader_version != 1:
        raise ValueError("Only simple unpartitioned Bronze tables are supported")
    return spark.read.parquet(*table.file_uris())


if __name__ == "__main__":
    import json
    manifest, = Path("data/raw/olist").glob("batch=*/manifest.json")
    spark = session()
    try:
        for source, info in json.loads(manifest.read_bytes())["files"].items():
            name = Path(source).stem.removeprefix("olist_").removesuffix("_dataset")
            frame = read_snapshot(spark, Path("data/bronze/olist") / name, version=0)
            count = frame.count()
            if count != info["rows"]:
                raise ValueError(f"Count mismatch in {name}")
            print(name, count, flush=True)
            if name == "orders":
                frame.createOrReplaceTempView("orders")
                spark.sql("SELECT order_status, count(*) AS orders FROM orders GROUP BY order_status ORDER BY orders DESC").show()
    finally:
        spark.stop()
