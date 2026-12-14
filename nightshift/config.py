"""All the knobs in one place. If a rule or threshold changes, change it here."""
from __future__ import annotations

from datetime import timedelta, timezone

# --- output contract -------------------------------------------------------
HANDOVER_REF = "NOC-7324"          # must be a top-level field of every JSON the API returns

# --- time ------------------------------------------------------------------
INTERVAL_S = 300                    # one reading every 5 minutes
IST = timezone(timedelta(hours=5, minutes=30))   # maintenance windows are written in IST
                                                 # the KPI feed is UTC (the 'Z' suffix)

# --- R2: late rows ----------------------------------------------------------
# A row arrives at most 2 hours after its interval. We hold an interval open until
# the feed has moved more than 2 hours past it, then close it.
LATE_ALLOWANCE_S = 2 * 3600
LATE_SLOTS = LATE_ALLOWANCE_S // INTERVAL_S      # 24 intervals

# --- R5: incidents ----------------------------------------------------------
MIN_DOWN_RUN = 2                    # 2+ consecutive down intervals = incident

# --- data dictionary correction ---------------------------------------------
# The dictionary says prb_util is a percentage (0-100) for every vendor.
# In the data, CHARLIE cells report a fraction (0-1). We multiply by 100 to
# bring them onto the same scale as everybody else (R7).
PRB_SCALE_BY_VENDOR = {"CHARLIE": 100.0}

# --- sleeping cells ---------------------------------------------------------
# A cell is "sleeping" when it reports itself available, carries zero traffic,
# and its OWN previous day shows it is normally busy at that time of day.
SLEEP_BASELINE_HALF_WIDTH = 3       # look at +-3 slots (35 min) around the same time yesterday
SLEEP_BASELINE_MIN_ACTIVE = 6       # ...and call it "normally busy" if >= 6 of those 7 had traffic
SLEEP_MIN_RUN = 6                   # at least 6 silent intervals in a row (30 min)

# --- pipeline ---------------------------------------------------------------
CHUNK_LINES = 5000                  # lines handed to a worker at a time
QUEUE_DEPTH = 8                     # chunks queued per worker: this is what keeps memory bounded
