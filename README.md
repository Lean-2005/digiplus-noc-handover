RECEIPT: <DGP1.eyJ2IjoxLCJyIjoiMjMyMTI3IiwibiI6IkxlYW4gV2FsdGVyIFBlcmVpcmEiLCJzIjoxNzk3MjI3MjQ2Mjc2LCJhIjp7ImExIjoiMjczLDM5NyIsImEyIjoiNjcsMzMzLjk4IiwiYTMiOiIyNCIsImE0IjoiNDIuMDYiLCJhNSI6Ik1IMTAxNy0yLCBNSDExNzctMSwgTUgxNTAwLTEsIE1INDgwOC0yLCBNSDg5ODQtMywgTUg5OTY5LTEiLCJhNiI6IjY3LDM0MS4zMTY5ODAgR0IiLCJhNyI6IjIxIn0sInQiOnsiYTEiOlsxOTU1MzI5LDM1MzkzOTVdLCJhMiI6WzE5NjU2MzUsMzU1MTg5NF0sImEzIjpbMTk3MzgzNywxOTczODM3XSwiYTQiOlsxOTgxOTk5LDE5ODE5OTldLCJhNSI6WzE5OTE5NjEsMTk5MTk2MV0sImE2IjpbNjkzNjYwMiw2OTM2NjAyXSwiYTciOls2OTUxNjYyLDY5NTE2NjJdfSwiY3IiOjY1MTk4NTksImciOjY5NjY3ODR9.181di62

# Night Shift Handover

## Submitted Answers
- **A1 (Clean readings):** 273,397
- **A2 (Total traffic, GB):** 67,333.98
- **A3 (Unplanned incidents):** 24
- **A4 (Mean PRB, %):** 42.06
- **A5 (Sleeping cells):** MH1017-2, MH1177-1, MH1500-1, MH4808-2, MH8984-3, MH9969-1
- **A6 (Total traffic after the change, GB):** 67,341.316980 GB
- **A7 (Unplanned incidents after the change):** 21>



\# Night shift handover



A streaming pipeline, incident and sleeping-cell detection, a JSON API and a web console for the 48 hours of `kpi\_5min.csv` (480 cells, 5-minute readings, Mon 7 Dec 2026 00:00 UTC to Tue 8 Dec 23:55 UTC).

Python 3.9+, \*\*standard library only\*\*: nothing to `pip install`.



\## Run it



```bash

\# put your three downloaded CSV files in data/ (they are not committed)

python run.py                 # ingest, detect, write out/results.json, serve the console

\# open http://127.0.0.1:8000/

```



Options: `--workers 4` (default), `--port 8000`, `--no-serve` (only write `out/results.json`), `--kpi/--cells/--maintenance PATH`.

Tests: `python -m unittest discover -s tests -v`   Benchmark: `python bench.py`



API (every JSON response, errors included, has `"handover\_ref": "NOC-7324"`):

`/api/summary` `/api/incidents\[?kind=planned|unplanned\&site=MH5848]` `/api/windows` `/api/sleeping` `/api/cells` `/api/grid` `/api/cell/<cell\_id>` `/api/status`



\## What I found



| | |

|---|---|

| Traffic carried (R3, 1 GB = 1e9 bytes) | \*\*67,333.98 GB\*\* (UTC 7 Dec 33,897.34 / 8 Dec 33,436.64) |

| Incidents (R4 to R6) | \*\*31 in total: 24 unplanned, 7 planned\*\* |

| Sleeping cells | \*\*6\*\*: MH1017-2, MH4808-2, MH1177-1, MH9969-1, MH1500-1, MH8984-3 |

| Average PRB utilisation (R7, after the fix below) | \*\*42.06 %\*\* (34.89 % if the dictionary were trusted) |

| Largest unplanned incident | MH5848, all 3 cells, 60 min, 9 Dec 02:05 to 03:05 IST, no ticket |

| Longest unplanned incident | MH1617, 2 cells, 85 min, 8 Dec 00:50 to 02:15 IST |

| Data cleaned | 278,776 rows read, 5,379 duplicates dropped, 273,397 readings kept, 90 counter restarts, 1,466 empty PRB values left out of the average |

| Approved windows where nothing went down | CHG-74631 (MH8429), CHG-74915 (MH8947) |



All of these are in the console and in `/api/summary`, which has more (per vendor, per day, busiest hour). I cross-checked traffic, PRB, duplicates, incidents and sleeping cells with an independent pandas calculation; they agree.



\## What was wrong in the data dictionary



The dictionary says `prb\_util` is a 0 to 100 percentage. \*\*For CHARLIE cells it is a 0 to 1 fraction\*\* (max 0.995 against 99.5 for ALPHA and BRAVO, mean 0.42 against 42). I multiply CHARLIE values by 100 (`PRB\_SCALE\_BY\_VENDOR` in `config.py`). After the fix all three vendors average about 42 %.



Other things in the data that are not dictionary errors, but matter: timestamps are UTC (`Z`) and the maintenance file is IST, so windows are converted before comparing; duplicate rows differ in `dl\_bytes\_total` (the lower `ingest\_seq` copy is truncated), which is why "highest `ingest\_seq` wins" matters; four cells were decommissioned during the window, so their silence is not an outage.



\## How it works (so I can explain it)



```

reader (main process) --line by line--> N workers (sharded by cell) --records--> detect --> out/results.json --> server + web/

```



\* \*\*Streaming.\*\* `pipeline.ingest` reads the file one line at a time and hands chunks of 5,000 lines to bounded queues (`QUEUE\_DEPTH`), so memory does not grow with file size. Each cell belongs to exactly one worker, so nothing needs to be shared between workers.

\* \*\*Late rows (R2) and duplicates (R1).\*\* A worker keeps each interval open until the feed is more than 2 hours past it, keeps the highest `ingest\_seq` per cell and interval, then closes intervals strictly oldest first. That is what makes "previous reading in time order" (R3) correct even when a row arrives late. A row that arrives after its interval was closed would break R2; it is counted (`too\_late\_dropped`, 0 in this data), never silently used.

\* \*\*Traffic (R3).\*\* volume = reading minus previous reading; a lower reading is a restart (volume = the reading); a cell's first reading counts as zero.

\* \*\*Incidents (R4 to R6).\*\* Down means `avail\_sec == 0` only. A run of 2+ consecutive down intervals on a cell is an incident; a missing row neither counts as down nor continues a run. Incidents of the same site that overlap in time merge into one. An incident is planned only if it lies completely inside a maintenance window of that site; one that only partly overlaps a window stays unplanned and says so in its `note`. Single down intervals are drawn on the map as "blips".

\* \*\*Sleeping cells (my method).\*\* A cell is flagged when, for at least 6 intervals (30 min) in a row, it reports `avail\_sec > 0`, carries exactly zero traffic, \*\*and\*\* its own previous day shows it is normally busy then (at least 6 of the 7 intervals around the same time yesterday had traffic). A cell that is quiet at that hour every day never passes the second test, so it is not flagged: 108 such cells are correctly ignored. All six suspects report 100 % availability and 0 connected users for 2.5 to 5 hours on day 2, while carrying between 5 and 52 GB in the same hours on day 1. A missing row inside a silent stretch does not end it. Thresholds are in `config.py`.

\* \*\*Console.\*\* `web/index.html`, one file, no external libraries: summary tiles, network chart, incident table (click a row to find it on the map), the full cell-by-time map (availability or traffic view, sortable by site, vendor or cluster), and one evidence card per sleeping cell with a day 1 versus day 2 chart.



Files: `nightshift/config.py` (all rules and thresholds), `pipeline.py` (streaming and workers), `detect.py` (incidents, sleeping cells), `report.py` (numbers and map grids), `server.py` (API), `cli.py`, `run.py`, `bench.py`, `tests/`.



\## Throughput



Ingest only (read, de-duplicate, order, volumes), 278,776 rows, median of 5 runs on a \*\*2-core\*\* machine:



| workers | rows per second |

|---|---|

| 1 | about 267,000 |

| 2 | about 454,000 |

| 4 | about 467,000 |



4 workers is 1.75 times faster than 1. It stops improving past 2 because that machine only has 2 cores; on more cores it should keep scaling until the single reader process becomes the limit. Run `python bench.py` to measure on yours. End to end (ingest plus detection plus building the map data) takes about 1 second.



\## What I cut



\* No live/incremental updates: the console shows the result of one complete run, not a feed that keeps moving.

\* Sleeping-cell baseline is "the same cell yesterday". With only 2 days that is all there is; day 1 can never be flagged. A cell that was already asleep the day before would not be caught.

\* The CSV is split on commas without quote handling (the file has no quoted fields).

\* Maintenance windows are matched per site; I did not model overlapping or back-to-back windows beyond "fully inside one window".

\* No authentication, and the server only listens on 127.0.0.1.



