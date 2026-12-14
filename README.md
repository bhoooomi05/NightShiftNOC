DGP1.eyJ2IjoxLCJyIjoiMjMxMDUzIiwibiI6IkJob29taSBLb2xpIiwicyI6MTc5NzIyNzcwMjU4MCwiYSI6eyJhMSI6IjI3MjUzNSIsImEyIjoiNjQxNzguODIiLCJhMyI6IjIzIiwiYTQiOiI0Mi4xMCIsImE1IjoiTUgxNTg5LTEsTUg1MDQ4LTMsTUg3Mzg1LTEsTUg3ODM0LTIsTUg4MTM3LTMiLCJhNiI6IjY0MTgzLjQwIiwiYTciOiIyMCJ9LCJ0Ijp7ImExIjpbNjAzODE1MCw2MDM4MTUwXSwiYTIiOls2MDQ5NTM4LDYwNDk1MzhdLCJhMyI6WzYwNTkxNzgsNjA1OTQyNF0sImE0IjpbNjA2MTQ2Niw2MDYyNTE1XSwiYTUiOls2MDc2NTc4LDYwNzY1NzhdLCJhNiI6WzYwOTE2MjUsNjA5MTYyNV0sImE3IjpbNjEwMDk0Miw2MTAwOTQyXX0sImNyIjozNjIwOTA1LCJnIjo2MTE1MDA1fQ.2413dm

# Problem:
The job : A mobile network has 480 cells. Each cell sends one row of counters every 5 minutes. You have 48 hours of rows, in the order they arrived. Rows can be late or sent twice.
Find out what broke last night, how much traffic the network carried, and which cells look healthy but carry nothing.

# Solution
# NOC Intelligence

FastAPI + SQLite + a single-page dashboard. Every JSON API response carries top-level `handover_ref: "NOC-2870"`.

## Run
```bash
pip install fastapi uvicorn python-multipart httpx pytest
uvicorn main:app --port 8000        # open http://localhost:8000
# Upload kpi_5min.csv, kpi_late.csv, cells.csv, maintenance.csv (or leave them in ./data), press "Process data"
python bench.py                     # 1 vs 4 worker throughput -> benchmark.json (shown on the Pipeline tab)
python -m pytest tests -q
```
Accepted upload names (exact, case-sensitive): `kpi_5min.csv`, `kpi_late.csv`, `cells.csv`, `maintenance.csv`. `kpi_late.csv` is optional for processing but required for the updated A6/A7 results. Uploads are saved to `uploads/<timestamp>/<exact name>`; originals in `data/` are never overwritten.


## Deploying (Render) and multi-user behaviour
Each browser gets its own session (an HttpOnly `noc_sid` cookie). Uploads, the staging database and the processed results are stored per session under `sessions/<id>/`, so one visitor's files and answers are never shown to another. A visitor who has uploaded nothing falls back to the bundled `data/` files. Sessions idle for more than 6 hours are deleted automatically, and each uploaded file is capped at 200 MB.

- Build command: `pip install -r requirements.txt`
- Start command: `uvicorn main:app --host 0.0.0.0 --port $PORT --proxy-headers --forwarded-allow-ips="*"`
- Run exactly ONE web process (do not use `--workers N` or a multi-worker gunicorn): results are held in that process's memory. The 4 analytics worker processes are separate and unaffected.
- Render's disk is ephemeral and free instances restart or sleep, which clears sessions; a visitor then simply uploads and processes again.

## Method
- `kpi_5min.csv` and `kpi_late.csv` are streamed row by row into SQLite (batched upserts); neither is loaded whole into memory.
- R1 across both files: one row per `(cell_id, ts)`, highest `ingest_seq` wins (`WHERE excluded.seq > kpi.seq`), so older readings never overwrite newer ones and re-ingestion is idempotent. A `kpi_orig` snapshot is taken before the late file is merged so A1-A5 stay "original".
- R3 (traffic): `dl_bytes_total` is a cumulative counter; traffic is recomputed from scratch per cell from the final de-duplicated series (delta between consecutive readings, first reading = 0, on a counter reset the current value is counted). Nothing is added incrementally, so late data cannot be double counted.
- Incidents: cell runs of consecutive 5-minute `avail_sec = 0` slots (a missing slot breaks a run), merged per site when overlapping, classed planned only if fully inside a maintenance window (IST converted to UTC). A3 uses the original threshold (>= 2 intervals) on original data; A7 uses the updated threshold (>= 3, `min_down_intervals`) on original + late data.
- Sleeping cell: not decommissioned, >= 12 consecutive slots (60 min) on day 2 with zero traffic delta while `avail_sec > 0`, where the same slots on day 1 carried >= 1 GB.
- Workers: analytics is partitioned by site across `ProcessPoolExecutor` workers (`workers` in config.json).

## Data dictionary: incorrect entry and actual finding
Finding from the data: `prb_util` is NOT one consistent unit. ALPHA and BRAVO report percent (0-99.5, mean about 42), but CHARLIE reports a 0-1 fraction (0-0.995, mean 0.42). config.json applies `prb_multiplier` CHARLIE = 100 before averaging. Also, `dl_bytes_total` is a cumulative counter (84 resets observed), not per-interval bytes. I did not have the data dictionary text itself, so I cannot quote which entry it gets wrong.

## Scope cuts
No authentication (visitors are separated by cookie only), no persistence of results across restarts (results are held in memory), and the cell map is a schematic, not geographic. No receipt generation exists in this project.

## Results (actual datasets)
| | Value |
|---|---|
| A1 clean readings (R1, original) | 272,535 |
| A2 original total traffic (GB) | 64,178.82 |
| A3 original unplanned incidents (>= 2) | 23 |
| A4 mean PRB % | 42.098 |
| A5 sleeping cells | MH1589-1,MH5048-3,MH7385-1,MH7834-2,MH8137-3 |
| A6 updated total traffic (GB) | 64,183.40 |
| A7 updated unplanned incidents (>= 3) | 20 |

Late file: 92 rows = 69 gaps filled + 23 replacements + 0 ignored as older. Updated clean readings: 272,604.

## Throughput (this run: 1 CPU core sandbox)
| Workers | Analytics readings/s (original + updated passes) | Ingest rows/s |
|---|---|---|
| 1 | 383,809 | 87,737 |
| 4 | 275,410 | 87,737 |

On a 1-core machine 4 workers is slower (process start-up and result transfer, no extra cores). Re-run `python bench.py` on your machine for a meaningful comparison.
## Tests
4 passed: dedup, late arrival, reset, traffic, gaps, overlap, timezone, maintenance, sleeping exclusion, handover_ref.


## Limitations
No authentication (anyone with the URL can upload). One processing run at a time. Results are held in memory, so reprocess after a restart. Incidents do not exclude decommissioned cells. Plotly loads from a CDN.
Receipt: NOT GENERATED. This project contains no receipt generator; paste the receipt issued by the external submission form here.

