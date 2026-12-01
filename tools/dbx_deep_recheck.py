#!/usr/bin/env python3
"""Deep re-check: for IFP jobs the shallow survey marked non-'ok', scan much
deeper run history (up to LIMIT runs) for the most recent run that actually has
driver logs, download + parse it. Updates reports/_dbx_survey/summary.json in
place. Read-only against Databricks (never triggers a run)."""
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

ENV = "prod"
LIMIT = int(sys.argv[1]) if len(sys.argv) > 1 else 80
OUT = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "reports", "_dbx_survey")
SUMMARY = os.path.join(OUT, "summary.json")
BUSINESS = ("OlapIngestTaskDatabricks", "DbAccessor", "DatabricksAccessor",
            "DataIngestDatabricks", "JdbcManager", "pipeline_drain", "optimize_table")


class PickedRun(TypedDict):
    run_id: int
    start_ms: int
    end_ms: int | None


def log(message: str) -> None:
    print(message, flush=True)


def deep_pick(client: WorkspaceClient, job_id: int) -> PickedRun | None:
    """Most recent run (scanning up to LIMIT, via the auto-paginating iterator
    since the API caps per-page limit at 25) that has a log-bearing cluster."""
    gen = client.jobs.list_runs(job_id=job_id, expand_tasks=False)
    for br in itertools.islice(gen, LIMIT):
        rid = br.run_id
        if br.start_time is None:
            continue
        try:
            if spa.dbx_run_targets(client, rid):
                return {"run_id": rid, "start_ms": br.start_time, "end_ms": br.end_time or None}
        except OSError:
            continue
    return None


def main() -> None:
    with open(SUMMARY) as summary_file:
        summary_rows = json.load(summary_file)
    client = spa.dbx_client(ENV)
    pending_rows = [summary_row for summary_row in summary_rows if summary_row["status"] != "ok"]
    log(f"deep re-check of {len(pending_rows)} non-ok jobs, scanning up to {LIMIT} runs each")
    for position, survey_row in enumerate(pending_rows, 1):
        job_name, jid = survey_row["job_name"], int(survey_row["job_id"])
        log(f"[{position}/{len(pending_rows)}] {job_name}")
        try:
            picked = deep_pick(client, jid)
            if not picked:
                survey_row["status"] = f"no log-bearing run in last {LIMIT}"
                _save(summary_rows)
                continue
            download = spa.dbx_download_run_logs(ENV, picked["run_id"])
            log_dir = download.get("dir")
            if not log_dir:
                survey_row["status"] = "empty download"
                _save(summary_rows)
                continue
            dest = os.path.join(OUT, job_name)
            shutil.rmtree(dest, ignore_errors=True)
            shutil.move(log_dir, dest)
            ev = fetch_databricks_logs(dest)
            survey_row.update({
                "run_id": str(picked["run_id"]),
                "run_window": f'{spa.epoch_ms_to_iso(picked["start_ms"])} -> {spa.epoch_ms_to_iso(picked.get("end_ms"))}',
                "bytes": download.get("total_bytes", 0), "files": len(download.get("files") or []),
                "events": len(ev),
                "business_events": sum(1 for e in ev if e.level != "PHASE" and e.logger.startswith(BUSINESS)),
                "phase_events": sum(1 for e in ev if e.level == "PHASE"),
                "top_loggers": [f"{n}x {lg}" for lg, n in Counter(e.logger for e in ev).most_common(6)],
                "status": "ok",
            })
            log(f"    FOUND: {survey_row['bytes']//1024} KB, {survey_row['events']} events, "
                f"business={survey_row['business_events']} phase={survey_row['phase_events']} run {picked['run_id']}")
        except (OSError, ValueError, KeyError) as exc:
            survey_row["status"] = f"ERROR: {type(exc).__name__}: {exc}"
            log(f"    {survey_row['status']}")
        _save(summary_rows)
    log("DEEP RE-CHECK DONE")


def _save(summary_rows: list[dict[str, object]]) -> None:
    with open(SUMMARY, "w") as summary_file:
        json.dump(summary_rows, summary_file, indent=2)


if __name__ == "__main__":
    main()
