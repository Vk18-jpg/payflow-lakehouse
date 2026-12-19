"""Local entry point for the simulator and Olist ingestion."""
import sys
from pathlib import Path

from src.payflow.ingestion.batch_loader import ingest
from src.payflow.ingestion.simulator import main

if __name__ == "__main__":
    if sys.argv[1:2] == ["olist"]:
        if len(sys.argv) != 3:
            sys.exit("Usage: python payflow.py olist ARCHIVE.zip")
        print(ingest(Path(sys.argv[2]), Path("data/raw/olist")))
    else:
        main()
