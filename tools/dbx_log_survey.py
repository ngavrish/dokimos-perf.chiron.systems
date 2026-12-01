#!/usr/bin/env python3
"""Survey IFP Databricks jobs: for each job, find its latest run that has driver
logs, download them (capped), parse, and score how analyzable they are. Writes
fixtures to reports/_dbx_survey/<job>/ and a summary JSON. Run from repo root with
the SPA venv so spa/databricks_logs import cleanly."""
from __future__ import annotations

import itertools
import json
import os
import shutil
import sys
from collections import Counter
from typing import TYPE_CHECKING, TypedDict

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import spa
from databricks_logs import fetch_databricks_logs

if TYPE_CHECKING:
    from databricks.sdk import WorkspaceClient

ENV = sys.argv[1] if len(sys.argv) > 1 else "prod"
_BASE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "reports")
OUT = os.path.join(_BASE, f"_dbx_survey_{ENV}" if ENV != "prod" else "_dbx_survey")
SUMMARY = os.path.join(OUT, "summary.json")
BUSINESS = ("OlapIngestTaskDatabricks", "DbAccessor", "DatabricksAccessor",
            "DataIngestDatabricks", "JdbcManager", "pipeline_drain", "optimize_table")

class PickedRun(TypedDict):
    run_id: int
    start_ms: int
    end_ms: int | None


class SurveyRow(TypedDict):
    job_id: str
    name: str
    status: str | None
    run_id: str | None
    run_window: str | None
    bytes: int
    files: int
    events: int
    business_events: int
    phase_events: int
    top_loggers: list[str]


def log(message: str) -> None:
    print(message, flush=True)


DEPTH = int(os.environ.get("DBX_SURVEY_DEPTH", "40"))

def pick_run_with_logs(client: WorkspaceClient, job_id: int) -> PickedRun | None:
    """Newest run (scanning up to DEPTH, via the auto-paginating iterator since
    the API caps per-page at 25) that has at least one log-bearing cluster."""
    for br in itertools.islice(client.jobs.list_runs(job_id=job_id, expand_tasks=False), DEPTH):
        if br.start_time is None:
            continue
        try:
            if spa.dbx_run_targets(client, br.run_id):
                return {"run_id": br.run_id, "start_ms": br.start_time, "end_ms": br.end_time or None}
        except OSError:
            continue
    return None

def main() -> None:
    os.makedirs(OUT, exist_ok=True)
    client = spa.dbx_client(ENV)
    jobs = [job for job in spa.dbx_list_jobs(ENV) if "ifp" in job["name"].lower()]
    log(f"surveying {len(jobs)} IFP jobs in {ENV}")
    survey_rows: list[SurveyRow] = []
    for i, j in enumerate(jobs, 1):
        name, jid = j["name"], int(j["job_id"])
        survey_row: SurveyRow = {"job_id": j["job_id"], "name": name, "status": None,
               "run_id": None, "run_window": None, "bytes": 0, "files": 0,
               "events": 0, "business_events": 0, "phase_events": 0, "top_loggers": []}
        log(f"[{i}/{len(jobs)}] {name}")
        try:
            r = pick_run_with_logs(client, jid)
            if not r:
                survey_row["status"] = "no log-bearing run (serverless / no log_conf)"
                survey_rows.append(survey_row)
                _save(survey_rows)
                continue
            survey_row["run_id"] = str(r["run_id"])
            survey_row["run_window"] = f'{spa.epoch_ms_to_iso(r["start_ms"])} -> {spa.epoch_ms_to_iso(r.get("end_ms"))}'
            download = spa.dbx_download_run_logs(ENV, r["run_id"])
            d = download.get("dir")
            if not d:
                survey_row["status"] = "empty download"
                survey_rows.append(survey_row)
                _save(survey_rows)
                continue
            dest = os.path.join(OUT, name)
            shutil.rmtree(dest, ignore_errors=True)
            shutil.move(d, dest)
            survey_row["bytes"] = download.get("total_bytes", 0)
            survey_row["files"] = len(download.get("files") or [])
            ev = fetch_databricks_logs(dest)
            survey_row["events"] = len(ev)
            survey_row["business_events"] = sum(1 for e in ev if e.level != "PHASE" and e.logger.startswith(BUSINESS))
            survey_row["phase_events"] = sum(1 for e in ev if e.level == "PHASE")
            survey_row["top_loggers"] = [f"{n}x {lg}" for lg, n in Counter(e.logger for e in ev).most_common(6)]
            survey_row["status"] = "ok"
            log(f"    {survey_row['bytes']//1024} KB, {survey_row['files']} files, {survey_row['events']} events, "
                f"business={survey_row['business_events']} phase={survey_row['phase_events']}")
        except (OSError, ValueError, KeyError) as exc:
            survey_row["status"] = f"ERROR: {type(exc).__name__}: {exc}"
            log(f"    {survey_row['status']}")
        survey_rows.append(survey_row)
        _save(survey_rows)
    log(f"DONE -> {SUMMARY}")

def _save(survey_rows: list[SurveyRow]) -> None:
    with open(SUMMARY, "w") as f:
        json.dump(survey_rows, f, indent=2)

if __name__ == "__main__":
    main()
