"""python run.py  ->  ingest the feed, detect, write out/results.json, serve the console."""
from __future__ import annotations

import argparse
import json
import os
import sys
import time

from . import config, detect, pipeline, report


def analyse(kpi: str, cells_path: str, maint: str, workers: int, quiet: bool = False) -> dict:
    """The whole job, start to finish. Returns the results document."""
    def progress(rows, secs):
        if not quiet:
            print(f"  ingested {rows:>8,} rows  ({rows / secs:,.0f} rows/s)", end="\r", flush=True)

    ing = pipeline.ingest(kpi, cells_path, workers=workers, progress=progress)
    if not quiet:
        print(" " * 60, end="\r")
    t1 = time.perf_counter()

    cells = detect.load_cells(cells_path)
    windows = detect.load_windows(maint)
    ds = detect.Dataset(ing["records"], cells)
    inc = detect.find_incidents(ds, windows)
    sl = detect.find_sleeping(ds)
    grids = report.build_grids(ds, inc)
    vendors = {c: m["vendor"] for c, m in cells.items()}
    naive = report.naive_prb_average(ing["records"], vendors)
    meta = {"source": os.path.basename(kpi), "workers": ing["workers"],
            "ingest_seconds": round(ing["elapsed_s"], 3), "ingest_rows_per_sec": round(ing["rows_per_sec"]),
            "detect_seconds": round(time.perf_counter() - t1, 3)}
    return report.build_results(ds, ing["stats"], inc, sl, grids, meta, windows, naive)


def print_headline(res: dict) -> None:
    s, p = res["summary"], res["pipeline"]
    st = p["stats"]
    print(f"Handover {res['handover_ref']}   window {res['time']['start_ist']} -> {res['time']['end_ist']} IST")
    print(f"  rows read {st.get('rows_read', 0):,}   duplicates removed {st.get('duplicates_removed', 0):,}   "
          f"readings kept {st.get('readings', 0):,}   restarts {st.get('restarts', 0)}   "
          f"too-late dropped {st.get('too_late_dropped', 0)}   bad rows {st.get('bad_rows', 0)}")
    print(f"  traffic {s['total_traffic_gb']:,.2f} GB   incidents {s['incidents_total']} "
          f"(unplanned {s['incidents_unplanned']}, planned {s['incidents_planned']})   "
          f"sleeping cells {s['sleeping_cells']}   avg PRB {s['avg_prb_pct']}%")
    print(f"  ingest {p['ingest_seconds']}s with {p['workers']} worker(s) = {p['ingest_rows_per_sec']:,} rows/s")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Night shift handover: pipeline + detection + console")
    ap.add_argument("--data-dir", default="data")
    ap.add_argument("--kpi", help="path to kpi_5min.csv (default: <data-dir>/kpi_5min.csv)")
    ap.add_argument("--cells", help="path to cells.csv")
    ap.add_argument("--maintenance", help="path to maintenance.csv")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--out", default=os.path.join("out", "results.json"))
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--no-serve", action="store_true", help="only write results.json")
    a = ap.parse_args(argv)

    kpi = a.kpi or os.path.join(a.data_dir, "kpi_5min.csv")
    cells = a.cells or os.path.join(a.data_dir, "cells.csv")
    maint = a.maintenance or os.path.join(a.data_dir, "maintenance.csv")
    for path in (kpi, cells, maint):
        if not os.path.exists(path):
            print(f"Missing input file: {path}\nPut kpi_5min.csv, cells.csv and maintenance.csv in {a.data_dir}/ "
                  f"or pass --kpi/--cells/--maintenance.", file=sys.stderr)
            return 2

    print(f"Reading {kpi} with {a.workers} worker(s)...")
    res = analyse(kpi, cells, maint, a.workers)
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    with open(a.out, "w", encoding="utf-8") as fh:
        json.dump(res, fh, separators=(",", ":"))
    print_headline(res)
    print(f"Wrote {a.out}")

    if not a.no_serve:
        from . import server
        server.serve(a.out, a.port)
    return 0
