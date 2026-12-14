Receipt: DGP1.eyJ2IjoxLCJyIjoiMjMxMDA3IiwibiI6IkFudWogU3VuaWwgQmhhdGthciIsInMiOjE3OTcyMjY5NzI3NzAsImEiOnsiYTEiOiIyNzM1OTAiLCJhMiI6IjcwMTQ2LjQwIiwiYTMiOiIxOCIsImE0IjoiNDIuMDglIiwiYTUiOiI1In0sInQiOnsiYTEiOls2OTEwMDQ5LDY5MTAwNDldLCJhMiI6WzY5MjU5NzgsNjkyNTk3OF0sImEzIjpbNjkyOTkyNSw2OTMwMjg5XSwiYTQiOls2OTQ3ODU5LDY5NDc4NTldLCJhNSI6WzY5NTY1MzMsNjk1NjUzM119LCJjciI6ODQ2MDY5MiwiZyI6ODYxOTU0M30.1t97wt5

# DigiPlus Network KPI Assessment

## What this project does

- Streams `kpi_5min.csv` with Python's `csv.DictReader`; it does not load the raw KPI file into memory.
- Routes every cell to one worker so a cell's records are deduplicated and ordered consistently.
- Uses one disk-backed SQLite shard per worker. Duplicate key is `(cell_id, ts)` and the row with the greatest `ingest_seq` wins.
- Calculates traffic from the per-cell running counter, including counter resets.
- Detects down runs, merges overlapping incidents on the same site, and classifies maintenance windows.
- Detects sleeping-cell candidates by comparing day 2 with the same time on day 1.
- Exposes a FastAPI JSON API and browser dashboard.

## Run

Python 3.10+ recommended.

```bash
python -m venv .venv
# Windows:
.venv\Scripts\activate
# macOS/Linux:
source .venv/bin/activate

pip install -r requirements.txt
python pipeline.py --kpi data/kpi_5min.csv --cells data/cells.csv --maintenance data/maintenance.csv --workers 4
uvicorn app:app --reload
```

Open http://127.0.0.1:8000

Benchmark one and four workers:

```bash
python pipeline.py --workers 1 --output output_1
python pipeline.py --workers 4 --output output_4
```

Record the `rows_per_second` value printed by each run in this README. These are measured on the machine used for the run; do not copy benchmark numbers from another machine.

## Dictionary discrepancy found

The dictionary says ALPHA and CHARLIE report PRB as percentages and BRAVO as a 0–1 ratio. The uploaded data contradicts that statement:

- ALPHA values range from 0 to about 100.
- BRAVO values range from 0 to about 100.
- CHARLIE values range from 0 to about 1.

Therefore the pipeline treats ALPHA and BRAVO as percentages and multiplies CHARLIE PRB values by 100. The data wins over the incorrect dictionary line.

## Detection method

A sleeping-cell candidate must have at least 10 consecutive five-minute intervals on day 2 where it is available (`avail_sec > 0`) and carries zero downlink traffic, while the same cell carried positive traffic at the corresponding time on day 1. This is a chosen heuristic and is exposed in the dashboard output.

A missing reading is never treated as down. A down run requires `avail_sec == 0` for at least two consecutive timestamps exactly five minutes apart. Site incidents are merged only when their time ranges overlap. Planned classification requires the merged incident to fall fully within an approved maintenance window after converting IST to UTC.

## What is cut / limitations

- No authentication or login, as requested.
- The dashboard uses a compact canvas heatmap rather than a GIS map because the supplied files contain no geographic coordinates.
- Sleeping-cell detection is a transparent day-over-day heuristic, not a trained ML model.
- The included files cover a completed 48-hour batch. A production live service would keep a two-hour event-time watermark and checkpoint state while the feed is running.
- A6/A7 are not populated until the assessment's change request is supplied.

## Output contract

Every JSON API response includes top-level `handover_ref: "NOC-5686"`.

## Benchmark

Fill in after running on your machine:

| Workers | Raw rows | Elapsed seconds | Rows/second |
|---:|---:|---:|---:|
| 1 | 279069 | 8.879 | 31,431.63 |
| 4 | 279069 | 5.976 | 46,700.33 |
