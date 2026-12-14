"""Builds the one JSON document the API serves: headline numbers, incidents,
sleeping cells and the cell-by-time grids for the console map."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Dict, List

from . import config
from .detect import Dataset

GB = 1_000_000_000          # 1 GB = 1,000,000,000 bytes (brief, R3)


def _percentile(values: List[float], q: float) -> float:
    if not values:
        return 0.0
    v = sorted(values)
    return v[min(len(v) - 1, int(q * (len(v) - 1)))]


def build_grids(ds: Dataset, inc: dict) -> dict:
    """Two strings per cell, one character per 5-minute interval.

    status:  . no row   u up   p partly up (0 < avail < 300)   x decommissioned
             d down, part of an UNPLANNED incident   m down, part of a PLANNED incident
             b single down interval (a blip, not an incident under R5)
    traffic: . no row   0 no traffic   1..9 volume relative to that cell's own busy level
    """
    blips = {}
    for cell, slot in inc["blips"]:
        blips.setdefault(cell, set()).add(slot)
    status, traffic = {}, {}
    for cell, s in ds.series.items():
        meta = ds.cells[cell]
        decom = meta["decommissioned_slot"]
        marks = inc["down_marks"].get(cell, {})
        bl = blips.get(cell, ())
        ref = _percentile([v for v in s["volume"] if v], 0.95) or 1
        st, tr = [], []
        for i in range(ds.n):
            slot = ds.first + i
            a, v = s["avail"][i], s["volume"][i]
            if a is None:
                st.append("x" if decom is not None and slot >= decom else ".")
                tr.append(".")
                continue
            if a == 0:
                st.append(marks.get(slot) or ("b" if slot in bl else "d"))
            elif a < config.INTERVAL_S:
                st.append("p")
            else:
                st.append("u")
            tr.append("0" if v == 0 else str(min(9, 1 + int(8 * v / ref))))
        status[cell] = "".join(st)
        traffic[cell] = "".join(tr)
    return {"status": status, "traffic": traffic}


def build_summary(ds: Dataset, stats: dict, inc: dict, sl: dict, naive_prb: float) -> dict:
    incidents = inc["incidents"]
    total = 0
    by_vendor: Dict[str, int] = {}
    by_utc_day: Dict[str, int] = {}
    by_ist_day: Dict[str, int] = {}
    net_volume = [0] * ds.n
    net_down = [0] * ds.n
    prb_sum = prb_n = 0
    utc_day = [ds.iso(ds.first + i)[:10] for i in range(ds.n)]     # label each interval once, not 276k times
    ist_day = [ds.ist(ds.first + i)[:10] for i in range(ds.n)]
    prb_by_vendor: Dict[str, List[float]] = {}
    down_intervals = partial_intervals = 0
    for cell, s in ds.series.items():
        vendor = ds.cells[cell]["vendor"]
        for i in range(ds.n):
            v = s["volume"][i]
            if v is None:
                continue
            total += v
            net_volume[i] += v
            by_vendor[vendor] = by_vendor.get(vendor, 0) + v
            d_utc, d_ist = utc_day[i], ist_day[i]
            by_utc_day[d_utc] = by_utc_day.get(d_utc, 0) + v
            by_ist_day[d_ist] = by_ist_day.get(d_ist, 0) + v
            a = s["avail"][i]
            if a == 0:
                down_intervals += 1
                net_down[i] += 1
            elif a < config.INTERVAL_S:
                partial_intervals += 1
            p = s["prb"][i]
            if p is not None:                                  # R7: empty values are left out
                prb_sum += p
                prb_n += 1
                pv = prb_by_vendor.setdefault(vendor, [0.0, 0])
                pv[0] += p
                pv[1] += 1

    unplanned = [x for x in incidents if not x["planned"]]
    planned = [x for x in incidents if x["planned"]]
    biggest = max(unplanned, key=lambda x: (x["cells_affected"], x["duration_min"]), default=None)
    longest = max(unplanned, key=lambda x: (x["duration_min"], x["cells_affected"]), default=None)
    busiest_i = max(range(ds.n), key=lambda i: net_volume[i])
    hour_vol: Dict[int, int] = {}
    for i, v in enumerate(net_volume):
        h = int(ds.ist(ds.first + i)[11:13])
        hour_vol[h] = hour_vol.get(h, 0) + v
    busiest_hour_ist = max(hour_vol, key=hour_vol.get)

    return {
        "total_traffic_gb": round(total / GB, 2),
        "traffic_gb_by_utc_day": {k: round(v / GB, 2) for k, v in sorted(by_utc_day.items())},
        "traffic_gb_by_ist_day": {k: round(v / GB, 2) for k, v in sorted(by_ist_day.items())},
        "traffic_gb_by_vendor": {k: round(v / GB, 2) for k, v in sorted(by_vendor.items())},
        "incidents_total": len(incidents),
        "incidents_unplanned": len(unplanned),
        "incidents_planned": len(planned),
        "unplanned_cell_intervals_down": sum(x["down_cell_intervals"] for x in unplanned),
        "planned_cell_intervals_down": sum(x["down_cell_intervals"] for x in planned),
        "largest_unplanned_incident": biggest and {k: biggest[k] for k in ("id", "site", "cells_affected", "duration_min", "start_ist", "end_ist")},
        "longest_unplanned_incident": longest and {k: longest[k] for k in ("id", "site", "cells_affected", "duration_min", "start_ist", "end_ist")},
        "sleeping_cells": len(sl["suspects"]),
        "sleeping_cell_ids": [x["cell"] for x in sl["suspects"]],
        "avg_prb_pct": round(prb_sum / prb_n, 2) if prb_n else None,
        "avg_prb_pct_by_vendor": {k: round(v[0] / v[1], 2) for k, v in sorted(prb_by_vendor.items())},
        "avg_prb_pct_if_dictionary_were_trusted": round(naive_prb, 2),
        "down_cell_intervals_total": down_intervals,
        "single_interval_blips": len(inc["blips"]),
        "partial_availability_intervals": partial_intervals,
        "busiest_interval_ist": ds.ist(ds.first + busiest_i),
        "busiest_hour_ist": busiest_hour_ist,
        "windows_without_incident": [w["ticket"] for w in inc["windows_without_incident"]],
        "cells_total": len(ds.cells),
        "cells_decommissioned": sum(1 for c in ds.cells.values() if c["status"] == "decommissioned"),
        "quiet_cells_correctly_ignored": sl["quiet_cells_ignored"],
        "network_volume_gb": [round(v / GB, 2) for v in net_volume],
        "network_cells_down": net_down,
    }


def naive_prb_average(records: Dict[str, list], vendors: Dict[str, str]) -> float:
    """What the average would be if we trusted the dictionary (no CHARLIE rescale)."""
    scale = config.PRB_SCALE_BY_VENDOR
    s = n = 0
    for cell, recs in records.items():
        k = scale.get(vendors.get(cell, ""), 1.0)
        for rec in recs:
            if rec[4] is not None:
                s += rec[4] / k
                n += 1
    return s / n if n else 0.0


def build_results(ds, stats, inc, sl, grids, meta, windows, naive_prb) -> dict:
    cells = []
    for cell_id, c in ds.cells.items():
        cells.append({"id": cell_id, "site": c["site_id"], "cluster": c["cluster"], "vendor": c["vendor"],
                      "band_mhz": int(c["band_mhz"]), "status": c["status"],
                      "decommissioned_at": c["decommissioned_at"] or None})
    cells.sort(key=lambda c: (c["site"], c["id"]))
    return {
        "handover_ref": config.HANDOVER_REF,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "time": {"first_slot": ds.first, "n_intervals": ds.n, "interval_s": config.INTERVAL_S,
                 "start_utc": ds.iso(ds.first), "end_utc": ds.iso(ds.last + 1),
                 "start_ist": ds.ist(ds.first), "end_ist": ds.ist(ds.last + 1)},
        "pipeline": {**meta, "stats": stats},
        "summary": build_summary(ds, stats, inc, sl, naive_prb),
        "incidents": inc["incidents"],
        "windows": [{k: w[k] for k in ("ticket", "site_id", "activity", "start_ist", "end_ist")} for w in windows],
        "sleeping": sl["suspects"],
        "cells": cells,
        "grid": grids,
    }
