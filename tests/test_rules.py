"""Rule-by-rule tests on tiny hand-made feeds.   Run:  python -m unittest discover -s tests -v"""
import unittest

from nightshift import config
from nightshift.detect import Dataset, find_incidents, find_sleeping
from nightshift.pipeline import ShardProcessor

VENDORS = {"A-1": "ALPHA", "C-1": "CHARLIE"}


def row(seq, ts, cell, dl, prb="10", rrc=5, avail=300):
    return f"{seq},2026-12-07T{ts}:00Z,{cell},{dl},{prb},{rrc},0,1,{avail}\n"


def run(lines, vendors=VENDORS):
    p = ShardProcessor(vendors)
    p.feed(lines)
    p.close_all()
    return p


class PipelineRules(unittest.TestCase):
    def test_r1_highest_seq_wins(self):
        p = run([row(1, "00:00", "A-1", 100), row(2, "00:05", "A-1", 500),
                 row(3, "00:05", "A-1", 900), row(4, "00:05", "A-1", 700)] )
        vols = [r[1] for r in p.out["A-1"]]
        self.assertEqual(vols, [0, 600])               # seq 4 is the highest, so counter 700: 700 - 100
        self.assertEqual(p.stats["duplicates_removed"], 2)

    def test_r3_first_reading_zero_delta_and_restart(self):
        p = run([row(1, "00:00", "A-1", 1000), row(2, "00:05", "A-1", 1600), row(3, "00:10", "A-1", 250)])
        self.assertEqual([r[1] for r in p.out["A-1"]], [0, 600, 250])   # restart: volume = the reading itself
        self.assertEqual(p.stats["restarts"], 1)

    def test_r3_late_row_is_applied_in_time_order(self):
        # 00:05 arrives after 00:10 (late). Delta must still be taken in TIME order.
        p = run([row(1, "00:00", "A-1", 1000), row(2, "00:10", "A-1", 1900), row(3, "00:05", "A-1", 1400)])
        self.assertEqual([r[1] for r in p.out["A-1"]], [0, 400, 500])

    def test_r7_empty_prb_left_out_and_charlie_rescaled(self):
        p = run([row(1, "00:00", "C-1", 0, prb="0.5"), row(2, "00:05", "C-1", 0, prb=""),
                 row(3, "00:00", "A-1", 0, prb="50")])
        self.assertEqual([r[4] for r in p.out["C-1"]], [50.0, None])
        self.assertEqual(p.out["A-1"][0][4], 50.0)

    def test_row_beyond_two_hours_is_counted_not_silently_used(self):
        lines = [row(1, "00:00", "A-1", 10)] + [row(2 + i, f"{h:02d}:00", "A-1", 10) for i, h in enumerate(range(1, 4))]
        late = [row(9, "00:05", "A-1", 20)]             # 3h late: breaks R2
        p = ShardProcessor(VENDORS)
        p.feed(lines)                                   # intervals close between chunks...
        p.feed(late)                                    # ...so this one arrives after 00:05 was closed
        p.close_all()
        self.assertEqual(p.stats["too_late_dropped"], 1)


def make_ds(avail_by_cell, cells=None):
    cells = cells or {c: {"site_id": c.split("-")[0], "vendor": "ALPHA", "cluster": "CL-01", "band_mhz": "700",
                          "status": "active", "decommissioned_at": "", "decommissioned_slot": None}
                      for c in avail_by_cell}
    recs = {c: [(1000 + i, 5, a, 1, 10.0, 0, 0) for i, a in enumerate(av) if a is not None]
            for c, av in avail_by_cell.items()}
    return Dataset(recs, cells)


class IncidentRules(unittest.TestCase):
    def test_single_down_interval_is_not_an_incident_and_missing_is_not_down(self):
        ds = make_ds({"S1-1": [300, 0, 300, None, 300, 0, None, 0, 300]})
        inc = find_incidents(ds, [])
        self.assertEqual(inc["incidents"], [])         # blips only: a missing row breaks the run
        self.assertEqual(len(inc["blips"]), 3)

    def test_overlapping_cells_of_one_site_merge_into_one_incident(self):
        ds = make_ds({"S1-1": [300, 0, 0, 300, 300, 300], "S1-2": [300, 300, 0, 0, 300, 300], "S2-1": [300, 0, 0, 300, 300, 300]})
        incs = find_incidents(ds, [])["incidents"]
        self.assertEqual(sorted((i["site"], i["cells_affected"], i["duration_min"]) for i in incs),
                         [("S1", 2, 15), ("S2", 1, 10)])

    def test_planned_only_when_fully_inside_window(self):
        ds = make_ds({"S1-1": [300, 0, 0, 300, 300, 300, 300, 0, 0, 0, 300]})
        f = ds.first
        win = lambda a, b: [{"ticket": "T", "site_id": "S1", "activity": "x", "start_slot": f + a, "end_slot": f + b}]
        self.assertEqual([i["planned"] for i in find_incidents(ds, win(1, 3))["incidents"]], [True, False])
        partial = find_incidents(ds, win(2, 5))["incidents"][0]
        self.assertFalse(partial["planned"])           # starts before the window opens: unplanned
        self.assertIn("outside its window", partial["note"])


class SleepingRules(unittest.TestCase):
    def _ds(self, today_silent, yesterday_busy=True):
        cell = {"site_id": "S1", "vendor": "ALPHA", "cluster": "c", "band_mhz": "700", "status": "active",
                "decommissioned_at": "", "decommissioned_slot": None}
        recs = []
        for i in range(576):
            if i < 288:
                vol_step = 100 if yesterday_busy else 0
            else:
                vol_step = 0 if (today_silent[0] <= i - 288 < today_silent[1]) else (100 if yesterday_busy else 0)
            recs.append((i, vol_step, 300, 5 if vol_step else 0, 10.0, 0, 0))
        return Dataset({"S1-1": recs}, {"S1-1": cell})

    def test_busy_yesterday_silent_today_is_flagged(self):
        sl = find_sleeping(self._ds((100, 130)))
        self.assertEqual([s["cell"] for s in sl["suspects"]], ["S1-1"])

    def test_quiet_at_the_same_time_every_day_is_not_flagged(self):
        sl = find_sleeping(self._ds((100, 130), yesterday_busy=False))
        self.assertEqual(sl["suspects"], [])

    def test_short_silence_is_not_flagged(self):
        self.assertEqual(find_sleeping(self._ds((100, 103)))["suspects"], [])


if __name__ == "__main__":
    unittest.main()
