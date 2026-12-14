"""Turns cleaned per-cell records into things an operator cares about:
incidents (R4-R6) and sleeping cells.

Everything here is plain Python over per-cell lists, no pandas, so it runs anywhere.
"""
from __future__ import annotations

import csv
from calendar import timegm
from datetime import datetime, timezone
from time import strptime
from typing import Dict, List, Optional

from . import config

SLOTS_PER_DAY = 86400 // config.INTERVAL_S      # 288


# --------------------------------------------------------------------------
# loading the small reference files
# --------------------------------------------------------------------------
def _utc_slot(iso_z: str) -> int:
    return timegm(strptime(iso_z, "%Y-%m-%dT%H:%M:%SZ")) // config.INTERVAL_S


def load_cells(path: str) -> Dict[str, dict]:
    cells = {}
    with open(path, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            r["decommissioned_slot"] = _utc_slot(r["decommissioned_at"]) if r.get("decommissioned_at") else None
            cells[r["cell_id"]] = r
    return cells


def load_windows(path: str) -> List[dict]:
    """Maintenance windows are written in IST; the KPI feed is UTC. Convert once, here."""
    out = []
    with open(path, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            def to_slot(s):
                dt = datetime.strptime(s, "%Y-%m-%d %H:%M").replace(tzinfo=config.IST)
                return int(dt.timestamp()) // config.INTERVAL_S
            out.append({**r, "start_slot": to_slot(r["start_ist"]), "end_slot": to_slot(r["end_ist"])})
    return out


# --------------------------------------------------------------------------
# dataset: per-cell lists indexed by (slot - first_slot); None = no reading
# --------------------------------------------------------------------------
class Dataset:
    def __init__(self, records: Dict[str, list], cells: Dict[str, dict]):
        slots = [rec[0] for recs in records.values() for rec in recs]
        self.first = min(slots)
        self.last = max(slots)
        self.n = self.last - self.first + 1
        self.cells = cells
        self.series: Dict[str, Dict[str, list]] = {}
        for cell in cells:
            s = {k: [None] * self.n for k in ("volume", "avail", "rrc", "prb", "drops", "calls")}
            for slot, vol, avail, rrc, prb, drops, calls in records.get(cell, ()):
                i = slot - self.first
                s["volume"][i], s["avail"][i], s["rrc"][i] = vol, avail, rrc
                s["prb"][i], s["drops"][i], s["calls"][i] = prb, drops, calls
            self.series[cell] = s

    def iso(self, slot: int) -> str:
        return datetime.fromtimestamp(slot * config.INTERVAL_S, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def ist(self, slot: int) -> str:
        return datetime.fromtimestamp(slot * config.INTERVAL_S, tz=config.IST).strftime("%Y-%m-%d %H:%M")


# --------------------------------------------------------------------------
# incidents  (R4, R5, R6)
# --------------------------------------------------------------------------
def find_incidents(ds: Dataset, windows: List[dict]) -> dict:
    """
    R4  a cell is down only when avail_sec == 0 (a missing row is NOT down, and it breaks a run)
    R5  incident = >= MIN_DOWN_RUN consecutive down intervals for a cell;
        incidents of the same site that overlap in time are merged into one
    R6  an incident entirely inside a maintenance window of its site is planned
    """
    # 1) per-cell runs of consecutive down intervals
    cell_runs = []                      # (site, cell, start_slot, end_slot_exclusive)
    blips = []                          # (cell, slot): down for a single interval, not an incident
    for cell, s in ds.series.items():
        site = ds.cells[cell]["site_id"]
        avail = s["avail"]
        run_start: Optional[int] = None
        for i in range(ds.n + 1):
            down = i < ds.n and avail[i] == 0
            if down and run_start is None:
                run_start = i
            elif not down and run_start is not None:
                length = i - run_start
                if length >= config.MIN_DOWN_RUN:
                    cell_runs.append((site, cell, ds.first + run_start, ds.first + i))
                else:
                    blips.extend((cell, ds.first + k) for k in range(run_start, i))
                run_start = None

    # 2) merge per site when the time ranges overlap
    by_site: Dict[str, list] = {}
    for run in cell_runs:
        by_site.setdefault(run[0], []).append(run)
    merged = []
    for site, runs in by_site.items():
        runs.sort(key=lambda r: r[2])
        cur = None
        for _, cell, a, b in runs:
            if cur and a < cur["end"]:                       # overlap (touching end==start is NOT overlap)
                cur["end"] = max(cur["end"], b)
                cur["cells"].setdefault(cell, []).append((a, b))
            else:
                if cur:
                    merged.append(cur)
                cur = {"site": site, "start": a, "end": b, "cells": {cell: [(a, b)]}}
        merged.append(cur)

    # 3) classify against maintenance windows and describe
    windows_by_site: Dict[str, list] = {}
    for w in windows:
        windows_by_site.setdefault(w["site_id"], []).append(w)

    merged.sort(key=lambda m: (m["start"], m["site"]))
    incidents = []
    down_marks: Dict[str, Dict[int, str]] = {}               # cell -> slot -> 'd' (unplanned) / 'm' (planned)
    used_tickets = set()
    for k, m in enumerate(merged, 1):
        ws = windows_by_site.get(m["site"], [])
        inside = next((w for w in ws if w["start_slot"] <= m["start"] and m["end"] <= w["end_slot"]), None)
        partial = None
        if not inside:
            partial = next((w for w in ws if m["start"] < w["end_slot"] and w["start_slot"] < m["end"]), None)
        if inside:
            used_tickets.add(inside["ticket"])
        planned = inside is not None
        cell_ids = sorted(m["cells"])
        cell_intervals = sum(b - a for runs in m["cells"].values() for a, b in runs)
        for cell, runs in m["cells"].items():
            for a, b in runs:
                for slot in range(a, b):
                    down_marks.setdefault(cell, {})[slot] = "m" if planned else "d"
        vendors = sorted({ds.cells[c]["vendor"] for c in cell_ids})
        incidents.append({
            "id": f"INC-{k:03d}",
            "site": m["site"],
            "cluster": ds.cells[cell_ids[0]]["cluster"],
            "vendor": vendors[0] if len(vendors) == 1 else "/".join(vendors),
            "cells": cell_ids,
            "cells_affected": len(cell_ids),
            "cells_at_site": sum(1 for c in ds.cells.values() if c["site_id"] == m["site"]),
            "start_slot": m["start"], "end_slot": m["end"],
            "start_utc": ds.iso(m["start"]), "end_utc": ds.iso(m["end"]),
            "start_ist": ds.ist(m["start"]), "end_ist": ds.ist(m["end"]),
            "duration_min": (m["end"] - m["start"]) * config.INTERVAL_S // 60,
            "down_cell_intervals": cell_intervals,
            "planned": planned,
            "kind": "planned" if planned else "unplanned",
            "ticket": inside["ticket"] if inside else None,
            "activity": inside["activity"] if inside else None,
            "note": (f"Overlaps {partial['ticket']} but runs outside its window" if partial else None),
        })

    unused = [w for w in windows if w["ticket"] not in used_tickets]
    return {"incidents": incidents, "down_marks": down_marks, "blips": blips,
            "windows_without_incident": unused}


# --------------------------------------------------------------------------
# sleeping cells
# --------------------------------------------------------------------------
def find_sleeping(ds: Dataset) -> dict:
    """
    A sleeping cell: says it is available (avail_sec > 0) but carries zero traffic,
    at a time when the SAME cell was normally busy the day before.

    'Normally busy' at slot i = at least SLEEP_BASELINE_MIN_ACTIVE of the 7 slots around
    the same time yesterday had traffic. A cell that is silent at that hour every day
    never passes this test, so it is never flagged ("quiet at the same time every day is
    not asleep").  We need SLEEP_MIN_RUN silent intervals in a row to call it a suspect.
    """
    hw = config.SLEEP_BASELINE_HALF_WIDTH
    SLEEP_DAY = SLOTS_PER_DAY                                  # "yesterday" = 288 slots earlier
    suspects = []
    quiet_every_day = 0
    for cell, s in ds.series.items():
        vol, avail = s["volume"], s["avail"]
        flagged = [False] * ds.n
        for i in range(SLEEP_DAY, ds.n):                       # day 1 has no yesterday, so it is never flagged
            if avail[i] is None or avail[i] <= 0 or vol[i] != 0:
                continue                                       # not "available and silent"
            lo, hi = max(0, i - SLEEP_DAY - hw), min(ds.n, i - SLEEP_DAY + hw + 1)
            active = sum(1 for j in range(lo, hi) if vol[j])   # None and 0 both count as no traffic
            if active >= config.SLEEP_BASELINE_MIN_ACTIVE:
                flagged[i] = True

        # Group flagged intervals into runs. A MISSING reading neither confirms nor breaks a run
        # (we know nothing about it), so a run may bridge it; any other interval ends the run.
        runs = []                                              # (start_index, end_index_exclusive, silent_count)
        start = last = None
        count = 0
        for i in range(ds.n):
            if flagged[i]:
                if start is None:
                    start, count = i, 0
                last, count = i, count + 1
            elif avail[i] is None:
                continue
            elif start is not None:
                if count >= config.SLEEP_MIN_RUN:
                    runs.append((start, last + 1, count))
                start = None
        if start is not None and count >= config.SLEEP_MIN_RUN:
            runs.append((start, last + 1, count))

        if runs:
            run_info = []
            for a, b, count in runs:
                expected = sum(vol[k - SLEEP_DAY] or 0 for k in range(a, b))
                run_info.append({
                    "start_slot": ds.first + a, "end_slot": ds.first + b,
                    "start_utc": ds.iso(ds.first + a), "end_utc": ds.iso(ds.first + b),
                    "start_ist": ds.ist(ds.first + a), "end_ist": ds.ist(ds.first + b),
                    "intervals": count,                                   # silent readings in the episode
                    "minutes": (b - a) * config.INTERVAL_S // 60,         # length of the episode
                    "expected_gb": round(expected / 1e9, 2),          # what the same slots carried yesterday
                    "reported_available_pct": round(100 * sum(avail[k] or 0 for k in range(a, b) if avail[k] is not None) / (config.INTERVAL_S * count), 1),
                    "avg_rrc_conn": round(sum(s["rrc"][k] or 0 for k in range(a, b)) / count, 1),
                })
            meta = ds.cells[cell]
            suspects.append({
                "cell": cell, "site": meta["site_id"], "vendor": meta["vendor"],
                "cluster": meta["cluster"], "band_mhz": meta["band_mhz"],
                "silent_intervals": sum(r["intervals"] for r in run_info),
                "expected_gb": round(sum(r["expected_gb"] for r in run_info), 2),
                "runs": run_info,
                "slot_offset": ds.first,
                "volume_gb": [None if v is None else round(v / 1e9, 3) for v in vol],
            })
        else:
            # Not a suspect. Was it silent-but-available for a while anyway? Then it is a cell that is
            # just as quiet at that hour every day: the case the brief says must NOT be flagged.
            run = best = 0
            for i in range(SLEEP_DAY, ds.n):
                silent = avail[i] is not None and avail[i] > 0 and vol[i] == 0
                run = run + 1 if silent else 0
                best = max(best, run)
            if best >= config.SLEEP_MIN_RUN:
                quiet_every_day += 1

    suspects.sort(key=lambda x: -x["silent_intervals"])
    return {"suspects": suspects, "quiet_cells_ignored": quiet_every_day}
