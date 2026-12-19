"""Land a complete historical Olist ZIP as a content-addressed snapshot."""
import csv
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from shutil import copyfileobj
from tempfile import TemporaryDirectory
from zipfile import ZipFile

TABLES = "customers geolocation order_items order_payments order_reviews orders products sellers"
FILES = {f"olist_{table}_dataset.csv" for table in TABLES.split()}
FILES.add("product_category_name_translation.csv")


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def profile(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        columns = next(reader, [])
        count = 0
        for row in reader:
            if len(row) != len(columns):
                raise ValueError(f"Invalid row in {path.name} at line {reader.line_num}")
            count += 1
    if not columns or not count or len(set(columns)) != len(columns):
        raise ValueError(f"Missing data or invalid header in {path.name}")
    return dict(columns=columns, rows=count, bytes=path.stat().st_size, sha256=digest(path))


def ingest(archive, root):
    batch_id = digest(archive)
    target = root / f"batch={batch_id}"
    if target.exists():
        saved = json.loads((target / "manifest.json").read_bytes())
        if (saved["batch_id"] != batch_id or set(saved["files"]) != FILES
                or {p.name for p in target.iterdir()} != FILES | {"manifest.json"}
                or any(digest(target / name) != saved["files"][name]["sha256"]
                       for name in FILES)):
            raise ValueError("Stored snapshot changed")
        return f"skipped {target}"

    root.mkdir(parents=True, exist_ok=True)
    with ZipFile(archive) as source, TemporaryDirectory(dir=root) as tmp:
        if sorted(source.namelist()) != sorted(FILES):
            raise ValueError("Expected the nine original Olist CSV files")
        batch = Path(tmp) / "snapshot"
        batch.mkdir()
        files = {}
        for name in sorted(FILES):
            with source.open(name) as stream, (batch / name).open("wb") as output:
                copyfileobj(stream, output)
            files[name] = profile(batch / name)
        metadata = dict(source_system="olist", batch_id=batch_id, archive=archive.name,
                        ingested_at=datetime.now(timezone.utc).isoformat(), files=files)
        (batch / "manifest.json").write_text(json.dumps(metadata, indent=2), encoding="utf8")
        batch.rename(target)
    return f"published {target}"
