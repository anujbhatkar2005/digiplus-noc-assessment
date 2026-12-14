from __future__ import annotations

import argparse
import csv
import json
import multiprocessing as mp
import os
import queue
import sqlite3
import tempfile
import time
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

HANDOVER_REF = "NOC-5686"
KPI_FIELDS = [
    "ingest_seq", "ts", "cell_id", "dl_bytes_total", "prb_util",
    "rrc_conn", "drop_calls", "call_attempts", "avail_sec"
]
CLEAN_FIELDS = KPI_FIELDS + [
    "site_id", "vendor", "status", "decommissioned_at",
    "traffic_bytes", "prb_pct"
]


def worker_main(worker_id, work_queue, db_path, output_path, metadata):
    """Each worker owns a disk-backed SQLite shard and its assigned cells."""
    conn = sqlite3.connect(db_path)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS raw (
            ingest_seq INTEGER NOT NULL,
            ts TEXT NOT NULL,
            cell_id TEXT NOT NULL,
            dl_bytes_total INTEGER NOT NULL,
            prb_util REAL,
            rrc_conn INTEGER,
            drop_calls INTEGER,
            call_attempts INTEGER,
            avail_sec INTEGER,
            PRIMARY KEY (cell_id, ts)
        )
    """)
    upsert = """
        INSERT INTO raw VALUES (?,?,?,?,?,?,?,?,?)
        ON CONFLICT(cell_id, ts) DO UPDATE SET
            ingest_seq=excluded.ingest_seq,
            dl_bytes_total=excluded.dl_bytes_total,
            prb_util=excluded.prb_util,
            rrc_conn=excluded.rrc_conn,
            drop_calls=excluded.drop_calls,
            call_attempts=excluded.call_attempts,
            avail_sec=excluded.avail_sec
        WHERE excluded.ingest_seq > raw.ingest_seq
    """
    while True:
        batch = work_queue.get()
        if batch is None:
            break
        conn.executemany(upsert, batch)
        conn.commit()

    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=CLEAN_FIELDS)
        writer.writeheader()
        previous = {}
        cursor = conn.execute("""
            SELECT ingest_seq, ts, cell_id, dl_bytes_total, prb_util,
                   rrc_conn, drop_calls, call_attempts, avail_sec
            FROM raw ORDER BY cell_id, ts
        """)
        for row in cursor:
            (seq, ts, cell_id, counter, prb, rrc, drops, attempts, avail) = row
            prev = previous.get(cell_id)
            if prev is None:
                traffic = 0
            elif counter >= prev:
                traffic = counter - prev
            else:
                traffic = counter  # counter reset/restart
            previous[cell_id] = counter

            meta = metadata[cell_id]
            # Inspection of this dataset shows CHARLIE is the 0..1 vendor.
            prb_pct = None if prb is None else (
                prb * 100.0 if meta["vendor"] == "CHARLIE" else prb
            )
            writer.writerow({
                "ingest_seq": seq, "ts": ts, "cell_id": cell_id,
                "dl_bytes_total": counter, "prb_util": prb,
                "rrc_conn": rrc, "drop_calls": drops,
                "call_attempts": attempts, "avail_sec": avail,
                "site_id": meta["site_id"], "vendor": meta["vendor"],
                "status": meta["status"],
                "decommissioned_at": meta.get("decommissioned_at") or "",
                "traffic_bytes": traffic, "prb_pct": prb_pct
            })
    conn.close()


def load_metadata(path):
    with open(path, newline="", encoding="utf-8-sig") as f:
        return {r["cell_id"]: r for r in csv.DictReader(f)}


def parse_maintenance(path):
    windows = defaultdict(list)
    with open(path, newline="", encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            start = datetime.strptime(row["start_ist"], "%Y-%m-%d %H:%M").replace(
                tzinfo=ZoneInfo("Asia/Kolkata"))
            end = datetime.strptime(row["end_ist"], "%Y-%m-%d %H:%M").replace(
                tzinfo=ZoneInfo("Asia/Kolkata"))
            windows[row["site_id"]].append(
                (start.astimezone(ZoneInfo("UTC")), end.astimezone(ZoneInfo("UTC")))
            )
    return windows


def merge_site_incidents(cell_incidents):
    by_site = defaultdict(list)
    for incident in cell_incidents:
        by_site[incident["site_id"]].append(incident)

    merged = []
    for site, incidents in by_site.items():
        incidents.sort(key=lambda x: x["start"])
        current = None
        for item in incidents:
            if current is None or item["start"] >= current["end"]:
                if current:
                    merged.append(current)
                current = {
                    "site_id": site, "start": item["start"], "end": item["end"],
                    "cells": {item["cell_id"]}, "cell_incidents": 1
                }
            else:
                current["end"] = max(current["end"], item["end"])
                current["cells"].add(item["cell_id"])
                current["cell_incidents"] += 1
        if current:
            merged.append(current)
    return merged


def analyze(db_path, maintenance_path, output_dir, cell_count):
    conn = sqlite3.connect(db_path)
    conn.execute("""
        CREATE TABLE readings (
            ingest_seq INTEGER, ts TEXT, cell_id TEXT, dl_bytes_total INTEGER,
            prb_util REAL, rrc_conn INTEGER, drop_calls INTEGER, call_attempts INTEGER,
            avail_sec INTEGER, site_id TEXT, vendor TEXT, status TEXT,
            decommissioned_at TEXT, traffic_bytes INTEGER, prb_pct REAL,
            PRIMARY KEY(cell_id, ts)
        )
    """)
    # Import each worker's cleaned output incrementally; never read the KPI file
    # or a complete worker output into memory.
    for name in sorted(os.listdir(output_dir)):
        if not name.startswith("clean_worker_"):
            continue
        with open(Path(output_dir) / name, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            rows = []
            for r in reader:
                rows.append((
                    int(r["ingest_seq"]), r["ts"], r["cell_id"],
                    int(r["dl_bytes_total"]),
                    float(r["prb_util"]) if r["prb_util"] else None,
                    int(r["rrc_conn"]), int(r["drop_calls"]),
                    int(r["call_attempts"]), int(r["avail_sec"]),
                    r["site_id"], r["vendor"], r["status"],
                    r["decommissioned_at"],
                    int(r["traffic_bytes"]),
                    float(r["prb_pct"]) if r["prb_pct"] not in ("", None) else None
                ))
                if len(rows) >= 2000:
                    conn.executemany("INSERT INTO readings VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
                    conn.commit()
                    rows.clear()
            if rows:
                conn.executemany("INSERT INTO readings VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
                conn.commit()

    clean_count = conn.execute("SELECT COUNT(*) FROM readings").fetchone()[0]
    traffic_gb = conn.execute("SELECT COALESCE(SUM(traffic_bytes),0)/1000000000.0 FROM readings").fetchone()[0]
    mean_prb = conn.execute("SELECT AVG(prb_pct) FROM readings WHERE prb_pct IS NOT NULL").fetchone()[0]

    # Find consecutive down runs per cell. A gap in timestamps breaks a run.
    cell_incidents = []
    cursor = conn.execute("""
        SELECT cell_id, site_id, ts, avail_sec
        FROM readings ORDER BY cell_id, ts
    """)
    active = None
    previous_ts = None
    run_length = 0

    def finish_run():
        nonlocal active, run_length
        if active is not None and run_length >= 2:
            cell_incidents.append({
                "cell_id": active["cell_id"], "site_id": active["site_id"],
                "start": active["start"],
                "end": active["last"] + timedelta(minutes=5),
                "down_intervals": run_length
            })
        active = None
        run_length = 0

    for cell_id, site_id, ts_text, avail in cursor:
        ts = datetime.fromisoformat(ts_text.replace("Z", "+00:00"))
        is_down = avail == 0
        same_cell = active is None or active["cell_id"] == cell_id
        consecutive = previous_ts is not None and ts - previous_ts == timedelta(minutes=5)
        if not same_cell or not is_down or not consecutive:
            finish_run()
        if is_down:
            if active is None:
                active = {"cell_id": cell_id, "site_id": site_id, "start": ts, "last": ts}
                run_length = 1
            else:
                active["last"] = ts
                run_length += 1
        previous_ts = ts
    finish_run()

    site_incidents = merge_site_incidents(cell_incidents)
    windows = parse_maintenance(maintenance_path)
    for incident in site_incidents:
        incident["planned"] = any(
            incident["start"] >= start and incident["end"] <= end
            for start, end in windows.get(incident["site_id"], [])
        )
        incident["cells"] = sorted(incident["cells"])

    # Compare day 2 with the same time on day 1. Flag 10+ consecutive
    # five-minute intervals: available, zero traffic today, positive yesterday.
    pair_sql = """
        SELECT d2.cell_id, d2.ts
        FROM readings d2
        JOIN readings d1
          ON d1.cell_id=d2.cell_id
         AND substr(d1.ts,12,5)=substr(d2.ts,12,5)
        WHERE substr(d1.ts,1,10)=?
          AND substr(d2.ts,1,10)=?
          AND d1.traffic_bytes>0
          AND d2.traffic_bytes=0
          AND d2.avail_sec>0
        ORDER BY d2.cell_id, d2.ts
    """
    paired = conn.execute(pair_sql, ("2026-12-07", "2026-12-08"))
    sleeping = []
    current_cell = None
    last_ts = None
    run = 0
    best = 0

    def finish_sleep():
        nonlocal current_cell, best
        if current_cell is not None and best >= 10:
            sleeping.append({"cell_id": current_cell, "max_zero_run_intervals": best,
                             "max_zero_run_minutes": best * 5})
        best = 0

    for cell_id, ts_text in paired:
        ts = datetime.fromisoformat(ts_text.replace("Z", "+00:00"))
        if cell_id != current_cell:
            finish_sleep()
            current_cell, last_ts, run = cell_id, None, 0
        if last_ts is not None and ts - last_ts == timedelta(minutes=5):
            run += 1
        else:
            run = 1
        best = max(best, run)
        last_ts = ts
    finish_sleep()

    # Build a compact 480 x 576 heatmap. "."=available, "D"=down, "?"=missing.
    all_times = [r[0] for r in conn.execute(
        "SELECT DISTINCT ts FROM readings ORDER BY ts").fetchall()]
    time_index = {ts: i for i, ts in enumerate(all_times)}
    heat = {}
    for cell_id, ts, avail in conn.execute(
        "SELECT cell_id, ts, avail_sec FROM readings ORDER BY cell_id, ts"):
        if cell_id not in heat:
            heat[cell_id] = ["?"] * len(all_times)
        heat[cell_id][time_index[ts]] = "D" if avail == 0 else "."

    incident_json = []
    for x in sorted(site_incidents, key=lambda v: v["start"]):
        incident_json.append({
            "site_id": x["site_id"],
            "start": x["start"].isoformat(),
            "end": x["end"].isoformat(),
            "cells": x["cells"],
            "planned": x["planned"],
            "cell_incidents_merged": x["cell_incidents"]
        })

    results = {
        "handover_ref": HANDOVER_REF,
        "clean_readings": clean_count,
        "total_traffic_gb": round(traffic_gb, 2),
        "unplanned_incidents": sum(not x["planned"] for x in site_incidents),
        "planned_incidents": sum(x["planned"] for x in site_incidents),
        "mean_prb_pct": round(mean_prb, 2) if mean_prb is not None else None,
        "sleeping_cells": sleeping,
        "incidents": incident_json,
        "heatmap": {
            "timestamps": all_times,
            "cells": [{"cell_id": cid, "states": "".join(states)}
                      for cid, states in sorted(heat.items())]
        },
        "method": {
            "sleeping_rule": "10+ consecutive 5-minute intervals: available and zero traffic on day 2, while same time on day 1 had positive traffic",
            "prb_correction": "Observed data: ALPHA and BRAVO are percentages; CHARLIE is a 0..1 ratio multiplied by 100."
        }
    }
    Path(output_dir, "dashboard.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    conn.close()
    return results


def run(kpi_path, cells_path, maintenance_path, workers, output_dir):
    started = time.perf_counter()
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    # Make repeated runs deterministic without reusing stale SQLite tables/files.
    for old in out.glob("worker_*.db"):
        old.unlink()
    for old in out.glob("clean_worker_*.csv"):
        old.unlink()
    for old_name in ("clean.sqlite", "dashboard.json"):
        old = out / old_name
        if old.exists():
            old.unlink()
    metadata = load_metadata(cells_path)
    queues = [mp.Queue(maxsize=8) for _ in range(workers)]
    processes = []
    for i in range(workers):
        p = mp.Process(
            target=worker_main,
            args=(i, queues[i], str(out / f"worker_{i}.db"),
                  str(out / f"clean_worker_{i}.csv"), metadata)
        )
        p.start()
        processes.append(p)

    batches = [[] for _ in range(workers)]
    raw_rows = 0
    with open(kpi_path, newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        for r in reader:
            worker_id = hash(r["cell_id"]) % workers
            batches[worker_id].append((
                int(r["ingest_seq"]), r["ts"], r["cell_id"],
                int(r["dl_bytes_total"]),
                float(r["prb_util"]) if r["prb_util"] else None,
                int(r["rrc_conn"]), int(r["drop_calls"]),
                int(r["call_attempts"]), int(r["avail_sec"])
            ))
            raw_rows += 1
            if len(batches[worker_id]) >= 1000:
                queues[worker_id].put(batches[worker_id])
                batches[worker_id] = []

    for i in range(workers):
        if batches[i]:
            queues[i].put(batches[i])
        queues[i].put(None)
    for p in processes:
        p.join()
        if p.exitcode != 0:
            raise RuntimeError(f"Worker process exited with code {p.exitcode}")

    result = analyze(out / "clean.sqlite", maintenance_path, out, len(metadata))
    elapsed = time.perf_counter() - started
    result["pipeline"] = {
        "raw_rows": raw_rows,
        "workers": workers,
        "elapsed_seconds": round(elapsed, 3),
        "rows_per_second": round(raw_rows / elapsed, 2) if elapsed else None
    }
    Path(out, "dashboard.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result


def main():
    parser = argparse.ArgumentParser(description="DigiPlus 5-minute KPI streaming pipeline")
    parser.add_argument("--kpi", default="data/kpi_5min.csv")
    parser.add_argument("--cells", default="data/cells.csv")
    parser.add_argument("--maintenance", default="data/maintenance.csv")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--output", default="output")
    args = parser.parse_args()
    result = run(args.kpi, args.cells, args.maintenance, args.workers, args.output)
    print(json.dumps({k: v for k, v in result.items() if k not in ("heatmap", "incidents")}, indent=2))


if __name__ == "__main__":
    mp.freeze_support()
    main()