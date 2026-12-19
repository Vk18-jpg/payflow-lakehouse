"""PayFlow local source simulator and daily landing job."""
import argparse
import hashlib
import json
from contextlib import contextmanager
from datetime import date
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from urllib.request import urlopen


def payment(day, i):
    return dict(transaction_id=f"{day}-{i}", customer_id=i % 100,
                merchant_id=i % 10, amount_minor=100 + i * 37 % 50000,
                currency="INR", status="FAILED" if i % 13 == 0 else "SUCCESS",
                event_time=f"{day}T{i % 24:02}:00:00Z")


@contextmanager
def source(day, count):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            prefix = f"/payments/{day}/"
            if not self.path.startswith(prefix) or not self.path[len(prefix):].isdigit():
                return self.send_error(404)
            start = int(self.path[len(prefix):])
            end = min(start + 500, count)
            # Duplicate the first event at the end of the feed.
            rows = [payment(day, i % count) for i in range(start, end)]
            if end == count:
                rows.append(payment(day, 0))
            body = json.dumps(dict(items=rows, next=end if end < count else None)).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        worker = Thread(target=server.serve_forever, args=(0.05,))
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/payments/{day}/"
        finally:
            server.shutdown()
            worker.join()


def checksums(folder):
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(folder.iterdir()) if p.name != "manifest.json"}


def land(root, day, count):
    if count < 1:
        raise ValueError("Expected a positive transaction count")
    root.mkdir(parents=True, exist_ok=True)
    target = root / f"date={day}"
    config = dict(day=str(day), unique_payments=count, fixture_version=1)
    if target.exists():
        saved = json.loads((target / "manifest.json").read_text())
        if saved["config"] != config or saved["sha256"] != checksums(target):
            raise ValueError("Batch configuration or contents changed")
        return "skipped"
    with TemporaryDirectory(dir=root) as tmp:
        batch = Path(tmp) / "batch"
        batch.mkdir()
        customers = ["customer_id,email"] + [
            f"{i},user{i % 99}@example.test" for i in range(100)]
        (batch / "customers.csv").write_text("\n".join(customers) + "\n", encoding="utf8")
        merchants = [dict(merchant_id=i, name=f"Shop {i}") for i in range(10)]
        (batch / "merchants.json").write_bytes(json.dumps(merchants).encode())
        offset = total = 0
        with source(day, count) as url:
            while offset is not None:
                with urlopen(url + str(offset), timeout=10) as response:
                    raw = response.read()
                page = json.loads(raw)
                (batch / f"payments-{offset:09}.json").write_bytes(raw)
                total += len(page["items"])
                offset = page["next"]
        if total != count + 1:
            raise ValueError("Incomplete payment feed")
        manifest = dict(config=config, payment_rows=total, sha256=checksums(batch))
        (batch / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf8")
        batch.rename(target)
    return "published"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--day", type=date.fromisoformat, required=True)
    parser.add_argument("--count", type=int, default=1000)
    args = parser.parse_args()
    print(args.day, land(Path("data/landing"), args.day, args.count))
