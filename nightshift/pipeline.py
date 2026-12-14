"""Streaming ingest of kpi_5min.csv.

Shape of the pipeline
---------------------

    reader (main process)           workers (one process each)
    ---------------------           --------------------------
    read the file line by line  --> parse, de-duplicate, wait for late rows,
    route each line to a shard      turn the running counter into volumes
    (shard = hash of cell_id)       (all state for a cell lives in ONE worker)

Why shard by cell?  Everything stateful (duplicates, previous counter reading) is
per cell, so if one worker owns a cell it never has to talk to another worker.

Why a watermark?  Rows come in arrival order, so a late row for 10:00 can show up
after rows for 10:30.  R3 needs the previous reading *in time order*, so we hold
each interval open until the feed has moved more than 2 hours past it (R2), then
close it.  Intervals are closed strictly oldest-first, so deltas are computed in
time order.  Memory is therefore bounded: ~25 open intervals x 480 cells, not the
whole file.
"""
from __future__ import annotations

import calendar
import multiprocessing as mp
import time
import zlib
from collections import Counter
from typing import Dict, Iterable, List, Optional, Tuple

from . import config

# One finished reading: (slot, volume_bytes, avail_sec, rrc_conn, prb_pct_or_None, drop_calls, call_attempts)
Record = Tuple[int, int, int, int, Optional[float], int, int]


class ShardProcessor:
    """Pure, single-process logic. The worker processes just wrap this class,
    which also makes it easy to unit-test without any multiprocessing."""

    def __init__(self, vendor_by_cell: Dict[str, str]):
        self.vendor_by_cell = vendor_by_cell
        self.open: Dict[int, Dict[str, tuple]] = {}   # slot -> {cell -> raw row}
        self.last_counter: Dict[str, int] = {}        # cell -> last counter reading (closed intervals only)
        self.out: Dict[str, List[Record]] = {}        # cell -> finished records, oldest first
        self.stats: Counter = Counter()
        self.max_slot: Optional[int] = None
        self.closed_through: Optional[int] = None     # highest slot already closed
        self._slot_cache: Dict[str, int] = {}

    # -- parsing ------------------------------------------------------------
    def _slot(self, ts: str) -> int:
        s = self._slot_cache.get(ts)
        if s is None:
            s = calendar.timegm(time.strptime(ts, "%Y-%m-%dT%H:%M:%SZ")) // config.INTERVAL_S
            self._slot_cache[ts] = s
        return s

    def feed(self, lines: Iterable[str]) -> None:
        stats = self.stats
        for line in lines:
            f = line.strip().split(",")
            try:
                seq = int(f[0]); slot = self._slot(f[1]); cell = f[2]
                row = (seq, int(f[3]), f[4], int(f[5]), int(f[6]), int(f[7]), int(f[8]))
            except (ValueError, IndexError):
                stats["bad_rows"] += 1
                continue
            stats["rows_read"] += 1

            if self.closed_through is not None and slot <= self.closed_through:
                stats["too_late_dropped"] += 1        # broke R2; counted so it is visible
                continue
            if self.max_slot is None or slot > self.max_slot:
                self.max_slot = slot

            bucket = self.open.get(slot)
            if bucket is None:
                bucket = self.open[slot] = {}
            prev = bucket.get(cell)
            if prev is None:
                bucket[cell] = row
            else:                                      # R1: highest ingest_seq wins
                stats["duplicates_removed"] += 1
                if row[0] > prev[0]:
                    bucket[cell] = row
        self._close_ready()

    # -- closing intervals --------------------------------------------------
    def _close_ready(self) -> None:
        if self.max_slot is None:
            return
        horizon = self.max_slot - config.LATE_SLOTS    # slots strictly older than this can no longer get rows
        for slot in sorted(s for s in self.open if s < horizon):
            self._close(slot)
        # Everything before the horizon is now sealed, even intervals that never had a row:
        # a row for one of them arriving later would otherwise be processed out of time order.
        if self.closed_through is None or horizon - 1 > self.closed_through:
            self.closed_through = horizon - 1

    def close_all(self) -> None:
        """End of file: nothing more can arrive, close whatever is still open."""
        for slot in sorted(self.open):
            self._close(slot)

    def _close(self, slot: int) -> None:
        bucket = self.open.pop(slot)
        stats = self.stats
        for cell, (seq, counter, prb_raw, rrc, drops, calls, avail) in bucket.items():
            # R3: volume = this reading - previous reading; restart -> volume = reading;
            #     a cell's first reading counts as zero.
            last = self.last_counter.get(cell)
            if last is None:
                volume = 0
            elif counter < last:
                volume = counter
                stats["restarts"] += 1
            else:
                volume = counter - last
            self.last_counter[cell] = counter

            # R7 + dictionary fix: PRB as a 0-100 percentage, empty stays empty.
            if prb_raw == "":
                prb = None
                stats["prb_empty"] += 1
            else:
                prb = float(prb_raw) * config.PRB_SCALE_BY_VENDOR.get(self.vendor_by_cell.get(cell, ""), 1.0)

            self.out.setdefault(cell, []).append((slot, volume, avail, rrc, prb, drops, calls))
            stats["readings"] += 1
        self.closed_through = slot if self.closed_through is None else max(self.closed_through, slot)


# --------------------------------------------------------------------------
# multiprocessing wrapper
# --------------------------------------------------------------------------
def load_vendors(cells_path: str) -> Dict[str, str]:
    vendors = {}
    with open(cells_path, encoding="utf-8") as fh:
        header = fh.readline().strip().split(",")
        ci, vi = header.index("cell_id"), header.index("vendor")
        for line in fh:
            f = line.strip().split(",")
            if len(f) > max(ci, vi):
                vendors[f[ci]] = f[vi]
    return vendors


def _worker(shard: int, cells_path: str, in_q, out_q) -> None:
    proc = ShardProcessor(load_vendors(cells_path))
    while True:
        chunk = in_q.get()
        if chunk is None:
            break
        proc.feed(chunk)
    proc.close_all()
    out_q.put((shard, proc.out, dict(proc.stats)))


def ingest(kpi_path: str, cells_path: str, workers: int = 4, progress=None) -> dict:
    """Stream kpi_path through `workers` processes. Returns merged per-cell records + stats."""
    workers = max(1, workers)
    vendors = load_vendors(cells_path)
    shard_of = {cell: i % workers for i, cell in enumerate(sorted(vendors))}

    ctx = mp.get_context()                                    # fork on Linux/Mac, spawn on Windows
    in_qs = [ctx.Queue(maxsize=config.QUEUE_DEPTH) for _ in range(workers)]
    out_q = ctx.Queue()
    procs = [ctx.Process(target=_worker, args=(i, cells_path, in_qs[i], out_q), daemon=True)
             for i in range(workers)]
    for p in procs:
        p.start()

    t0 = time.perf_counter()
    pending: List[List[str]] = [[] for _ in range(workers)]
    rows = 0
    next_report = config.CHUNK_LINES * workers
    with open(kpi_path, encoding="utf-8") as fh:              # read one line at a time, never the whole file
        fh.readline()                                         # header
        for line in fh:
            cell = line.split(",", 3)[2]
            shard = shard_of.get(cell)
            if shard is None:
                shard = zlib.crc32(cell.encode()) % workers   # cell not in cells.csv: still process it
            buf = pending[shard]
            buf.append(line)
            rows += 1
            if len(buf) >= config.CHUNK_LINES:
                in_qs[shard].put(buf)                         # blocks when the worker is behind -> bounded memory
                pending[shard] = []
                if progress and rows >= next_report:
                    progress(rows, time.perf_counter() - t0)
                    next_report = rows + config.CHUNK_LINES * workers * 2
    for shard, buf in enumerate(pending):
        if buf:
            in_qs[shard].put(buf)
        in_qs[shard].put(None)                                # end-of-feed marker

    records: Dict[str, List[Record]] = {}
    stats: Counter = Counter()
    for _ in range(workers):
        _, out, st = out_q.get()
        records.update(out)                                   # cells never share a shard, so no clashes
        stats.update(st)
    for p in procs:
        p.join()
    elapsed = time.perf_counter() - t0
    stats["lines_in_file"] = rows
    return {"records": records, "stats": dict(stats), "elapsed_s": elapsed,
            "rows_per_sec": rows / elapsed if elapsed else 0.0, "workers": workers}
