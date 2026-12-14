RECEIPT: DGP1.eyJ2IjoxLCJyIjoiMjMxMDUzIiwibiI6IkJob29taSBLb2xpIiwicyI6MTc5NzIyNzcwMjU4MCwiYSI6eyJhMSI6IjI3MjUzNSIsImEyIjoiNjQxNzguODIiLCJhMyI6IjIzIiwiYTQiOiI0Mi4xMCIsImE1IjoiTUgxNTg5LTEsTUg1MDQ4LTMsTUg3Mzg1LTEsTUg3ODM0LTIsTUg4MTM3LTMiLCJhNiI6IjY0MTgzLjQwIiwiYTciOiIyMCJ9LCJ0Ijp7ImExIjpbNjAzODE1MCw2MDM4MTUwXSwiYTIiOls2MDQ5NTM4LDYwNDk1MzhdLCJhMyI6WzYwNTkxNzgsNjA1OTQyNF0sImE0IjpbNjA2MTQ2Niw2MDYyNTE1XSwiYTUiOls2MDc2NTc4LDYwNzY1NzhdLCJhNiI6WzYwOTE2MjUsNjA5MTYyNV0sImE3IjpbNjEwMDk0Miw2MTAwOTQyXX0sImNyIjozNjIwOTA1LCJnIjo2MTE1MDA1fQ.2413dm

# NOC Intelligence (NOC-2870)
## Run (Windows PowerShell)
    py -m venv .venv; .\.venv\Scripts\Activate.ps1
    pip install -r requirements.txt
    # copy the three CSVs into data\
    python -m pytest -q
    python benchmark.py
    uvicorn main:app --port 8000
Open http://localhost:8000 and press Process data.

## Architecture and schemas
CSV stream -> app/pipeline.py (single SQLite writer, UPSERT) -> app/analytics.py (read-only workers by site) -> main.py API -> app/index.html.
- kpi_5min.csv: ingest_seq, ts, cell_id, dl_bytes_total, prb_util, rrc_conn, drop_calls, call_attempts, avail_sec
- cells.csv: cell_id, site_id, cluster, vendor, band_mhz, status, decommissioned_at
- maintenance.csv: ticket, site_id, activity, start_ist, end_ist

## Results and rules (thresholds are assumptions; check against the official assignment)
- A1 = 272535: unique (cell, ts), highest ingest_seq kept.
- A2 = 64178.82 GB (1 GB = 1e9 bytes): per-cell counter differences; on a drop, the new value is counted. A gap's difference lands in the first reading after it.
- A3 = 23: down = avail_sec 0 for 2+ consecutive slots; a missing slot breaks the run; overlaps merged per site; planned only if fully inside a window (IST - 330 min).
- A4 = 42.098 %: CHARLIE prb_util is a 0-1 fraction (max 1.0; others reach 99.5), so it is multiplied by 100. No vendor dictionary file was supplied; this comes from the data.
- A5 = 5: Day 2 zero traffic while available for 60+ min, same Day 1 slots 1+ GB; cells with a decommission status or date excluded.
- A6/A7: pending the invigilator's change request.

## Benchmark (median of 3, analytics only, 1-CPU sandbox)
1 worker 0.569 s (478,972/s); 4 workers 0.912 s (298,832/s). Rerun on your machine.

## Tests
4 passed: dedup, late arrival, reset, traffic, gaps, overlap, timezone, maintenance, sleeping exclusion, handover_ref.

## Deploy (Render)
Push to GitHub, then New > Blueprint. CSVs are not committed: upload all three in the dashboard. Free-tier storage is temporary; for persistence add a paid disk and point database and upload_dir in config.json at it.


## Limitations
No authentication (anyone with the URL can upload). One processing run at a time. Results are held in memory, so reprocess after a restart. Incidents do not exclude decommissioned cells. Plotly loads from a CDN.
