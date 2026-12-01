#!/usr/bin/env python3
"""Richest-run pass: for the business-logger-emitting IFP pipelines, scan several
recent log-bearing runs, download+parse each, and keep the single run with the
MOST business-logger events (tiebreak: size) as a canonical fixture under
reports/_dbx_fixtures/<env>__<pipeline>/. Writes a manifest. Read-only against
Databricks (never triggers a run). Usage: dbx_richest_run.py [max_runs]"""
from __future__ import annotations

import itertools
import json
import os
import shutil
import sys
from typing import TypedDict

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import spa
from databricks_logs import fetch_databricks_logs

MAXRUNS = int(sys.argv[1]) if len(sys.argv) > 1 else 8
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FIX = os.path.join(ROOT, "reports", "_dbx_fixtures")
MANIFEST = os.path.join(FIX, "manifest.json")
BUSINESS = ("OlapIngestTaskDatabricks", "DbAccessor", "DatabricksAccessor",
            "DataIngestDatabricks", "JdbcManager", "pipeline_drain", "optimize_table")
# Families worth deep-scanning for richness (emit business loggers / phase markers).
FAMILIES = ("evaluation", "forecast", "allocation_availability")

class RunScore(TypedDict, total=False):
    business: int
    phase: int
    events: int
    bytes: int
    dir: str
    run_id: str
    start: str | None


ManifestRow = TypedDict(
    "ManifestRow",
    {
        "env": str,
        "name": str,
        "job_id": str,
        "run_id": str,
        "run_start": str | None,
        "scanned_runs": int,
        "bytes": int,
        "events": int,
        "business_events": int,
        "phase_events": int,
        "fixture_dir": str,
        "status": str,
    }, total=False,
)


def log(message: str) -> None:
    print(message, flush=True)


def candidates() -> list[tuple[str, int, str]]:
    seen, out = set(), []
    for env, p in [("prod", "reports/_dbx_survey/summary.json"),
                   ("uat", "reports/_dbx_survey_uat/summary.json")]:
        try:
            with open(os.path.join(ROOT, p)) as summary_file:
                summary_rows = json.load(summary_file)
        except (OSError, ValueError):
            continue
        for summary_row in summary_rows:
            if summary_row["status"] != "ok":
                continue
            job_name = summary_row["name"]
            if summary_row.get("business_events", 0) > 0 or any(family in job_name for family in FAMILIES):
                job_key = (env, summary_row["job_id"])
                if job_key not in seen:
                    seen.add(job_key)
                    out.append((env, int(summary_row["job_id"]), job_name))
    return out

def score(env: str, run_id: int) -> RunScore | None:
    """Download a run's logs, return (business, phase, events, bytes, tmpdir) or None."""
    download = spa.dbx_download_run_logs(env, run_id)
    log_dir = download.get("dir")
    if not log_dir:
        return None
    log_events = fetch_databricks_logs(log_dir)
    business_count = sum(1 for log_event in log_events if log_event.level != "PHASE" and log_event.logger.startswith(BUSINESS))
    phase_count = sum(1 for log_event in log_events if log_event.level == "PHASE")
    return {"business": business_count, "phase": phase_count, "events": len(log_events),
            "bytes": download.get("total_bytes", 0), "dir": log_dir, "run_id": str(run_id)}

def main() -> None:
    os.makedirs(FIX, exist_ok=True)
    cands = candidates()
    log(f"richest-run pass over {len(cands)} pipelines, up to {MAXRUNS} runs each")
    manifest: list[ManifestRow] = []
    for i, (env, jid, name) in enumerate(cands, 1):
        log(f"[{i}/{len(cands)}] {env}:{name}")
        client = spa.dbx_client(env)
        best: RunScore | None = None
        scanned = 0
        for base_run in itertools.islice(client.jobs.list_runs(job_id=jid, expand_tasks=False), MAXRUNS):
            if base_run.start_time is None:
                continue
            try:
                if not spa.dbx_run_targets(client, base_run.run_id):
                    continue
            except OSError:
                continue
            scanned += 1
            try:
                richness = score(env, base_run.run_id)
            except (OSError, ValueError, KeyError) as exc:
                log(f"    run {base_run.run_id} score err: {type(exc).__name__}")
                continue
            if not richness:
                continue
            richness["start"] = spa.epoch_ms_to_iso(base_run.start_time)
            if best is None or (richness["business"], richness["bytes"]) > (best["business"], best["bytes"]):
                if best:
                    shutil.rmtree(best["dir"], ignore_errors=True)
                best = richness
            else:
                shutil.rmtree(richness["dir"], ignore_errors=True)
        if not best:
            log("    no scorable runs")
            manifest.append({"env": env, "name": name, "status": "no logs"})
            _save(manifest)
            continue
        # Key the dir by env+job_id so different jobs that share a display name
        # (e.g. a scheduled job and its dev clone) don't overwrite each other.
        safe = "".join(c if (c.isalnum() or c in "._-") else "_" for c in name)
        dest = os.path.join(FIX, f"{env}__{jid}__{safe}")
        shutil.rmtree(dest, ignore_errors=True)
        shutil.move(best["dir"], dest)
        rec: ManifestRow = {"env": env, "name": name, "job_id": str(jid), "run_id": best["run_id"],
               "run_start": best["start"], "scanned_runs": scanned, "bytes": best["bytes"],
               "events": best["events"], "business_events": best["business"],
               "phase_events": best["phase"], "fixture_dir": os.path.relpath(dest, ROOT),
               "status": "ok"}
        manifest.append(rec)
        _save(manifest)
        log(f"    RICHEST: run {best['run_id']} ({best['start']}) {best['bytes']//1048576}MB "
            f"biz={best['business']} phase={best['phase']} (of {scanned} runs)")
    log("RICHEST-RUN PASS DONE -> " + MANIFEST)

def _save(manifest: list[ManifestRow]) -> None:
    with open(MANIFEST, "w") as manifest_file:
        json.dump(manifest, manifest_file, indent=2)

if __name__ == "__main__":
    main()
