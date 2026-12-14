"""Measure ingest throughput:  python bench.py [--runs 3] [--workers 1 4]
Ingest = read the file, de-duplicate, order, compute volumes (detection and the web page are not included)."""
import argparse
import os
import statistics

from nightshift import pipeline


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default="data")
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--workers", type=int, nargs="+", default=[1, 4])
    a = ap.parse_args()
    kpi, cells = os.path.join(a.data_dir, "kpi_5min.csv"), os.path.join(a.data_dir, "cells.csv")
    print(f"cpu cores: {os.cpu_count()}")
    for w in a.workers:
        rates = [pipeline.ingest(kpi, cells, workers=w)["rows_per_sec"] for _ in range(a.runs)]
        print(f"{w} worker(s): median {statistics.median(rates):,.0f} rows/s   (runs: {', '.join(f'{r:,.0f}' for r in rates)})")


if __name__ == "__main__":
    main()
