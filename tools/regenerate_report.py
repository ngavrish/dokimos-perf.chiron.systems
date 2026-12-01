#!/usr/bin/env python3
"""Regenerate an existing report in place, adding the Timeline tab from a
Databricks job log directory. Preserves `share_hash` and `id` so any
existing `/r/<hash>` or `/reports/<sprint>/<id>/` URL keeps working.

A new AES-256-GCM password is generated for the regenerated report -- the
original password is *not* recoverable, so anyone who had it will need the
new one (printed to stdout once at the end). This matches the system's
"password shown once at generation, never persisted" trust model.

Usage:
    python3 tools/regenerate_report.py <share_hash> [--dbx-logs <dir>]

If --dbx-logs is omitted, falls back to $DOKIMOS_DATABRICKS_LOG_DIR, then
to /Users/boberit/Downloads/logs.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import shutil
import sys
from datetime import datetime
from pathlib import Path
from typing import TypedDict, Union

# Make sibling modules importable when running directly.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import analyzer
from analyzer import LogEntry, LogsData
from databricks_logs import LogEvent, fetch_databricks_logs
from spa import REPORTS_DIR, _generate_report_password


class DatabricksSnapshot(TypedDict):
    files_saved: int
    bytes_saved: int


class ReportMetadata(TypedDict, total=False):
    share_hash: str
    urls: list[str]
    regenerated_at: str
    databricks: DatabricksSnapshot


CachedEntries = Union[LogsData, list[LogEntry]]


def _find_report_by_hash(share_hash: str) -> tuple[Path, ReportMetadata] | None:
    for sprint_dir in sorted(Path(REPORTS_DIR).iterdir()):
        if not sprint_dir.is_dir():
            continue
        for report_dir in sorted(sprint_dir.iterdir()):
            meta_path = report_dir / "metadata.json"
            if not meta_path.exists():
                continue
            try:
                data = json.loads(meta_path.read_text())
            except (OSError, ValueError):
                continue
            if data.get("share_hash") == share_hash:
                return report_dir, data
    return None


def _wrap_logs(cached_entries: CachedEntries) -> LogsData:
    return cached_entries if isinstance(cached_entries, dict) else {"content": cached_entries}


def _earliest_time(cached_entries: CachedEntries) -> str:
    entry_list = cached_entries if isinstance(cached_entries, list) else cached_entries.get("content", [])
    times: list[datetime] = []
    for cached_entry in entry_list:
        entry_time = cached_entry.get("time") if isinstance(cached_entry, dict) else None
        if not entry_time:
            continue
        with contextlib.suppress(ValueError):
            times.append(datetime.fromisoformat(entry_time.replace("Z", "+00:00")))
    if not times:
        return ""
    return min(times).strftime("%H:%M:%S")


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("share_hash", help="share_hash of the report to regenerate")
    ap.add_argument(
        "--dbx-logs",
        default=os.environ.get("DOKIMOS_DATABRICKS_LOG_DIR", "/Users/boberit/Downloads/logs"),
        help="Directory containing Databricks log4j/stdout/stderr files",
    )
    args = ap.parse_args(argv)

    found_report = _find_report_by_hash(args.share_hash)
    if not found_report:
        print(f"error: no report found with share_hash {args.share_hash!r}", file=sys.stderr)
        return 1
    report_dir, meta = found_report

    urls = meta.get("urls") or []
    if not urls:
        print(f"error: report {report_dir} has no urls in metadata", file=sys.stderr)
        return 1

    print(f"Regenerating: {report_dir}")
    print(f"  share_hash:   {args.share_hash}")
    print(f"  launches:     {len(urls)}")

    # Build inputs from cached launch JSONs -- no RP API calls.
    logs_list: list[LogsData] = []
    launch_labels: list[str] = []
    launch_ids: list[str] = []
    missing: list[str] = []
    for url in urls:
        launch_id = analyzer.extract_launch_id(url)
        cache_path = Path(analyzer.LOGS_DIR) / f"{launch_id}.json"
        if not cache_path.exists():
            missing.append(launch_id)
            continue
        entries = json.loads(cache_path.read_text())
        logs_list.append(_wrap_logs(entries))
        launch_labels.append(_earliest_time(entries) or launch_id)
        launch_ids.append(launch_id)

    if missing:
        print(f"error: missing cached logs for launches: {', '.join(missing)}", file=sys.stderr)
        print(f"       (looked in {analyzer.LOGS_DIR})", file=sys.stderr)
        return 1

    timings_list = [analyzer.analyze_timings(logs) for logs in logs_list]
    detailed_timings_list = [analyzer.analyze_timings_detailed(logs) for logs in logs_list]

    events: list[LogEvent] = []
    dbx_dir = args.dbx_logs
    if dbx_dir and os.path.isdir(dbx_dir):
        events = fetch_databricks_logs(dbx_dir)
        print(f"  databricks:   {len(events)} events from {dbx_dir}")
    else:
        print(f"  databricks:   no log dir at {dbx_dir} -- Timeline tab will be omitted")

    password = _generate_report_password()
    html = analyzer.generate_multi_comparison_html(
        launch_labels, logs_list, timings_list, detailed_timings_list,
        launch_ids=launch_ids,
        report_password=password,
        databricks_events=events,
    )

    # Atomic-ish write: rename through a tempfile next to the target so a
    # crash mid-write doesn't truncate the live report.
    index_path = report_dir / "index.html"
    tmp_path = report_dir / "index.html.tmp"
    tmp_path.write_text(html, encoding="utf-8")
    os.replace(tmp_path, index_path)

    # Persist the Databricks logs alongside the report (replacing any prior
    # snapshot) so the source data sticks with the artifact.
    dbx_files_saved = 0
    dbx_bytes_saved = 0
    if events and dbx_dir and os.path.isdir(dbx_dir):
        dst = report_dir / "databricks_logs"
        if dst.exists():
            shutil.rmtree(dst)
        dst.mkdir()
        for f in sorted(Path(dbx_dir).iterdir()):
            if not f.is_file():
                continue
            if not (f.name.startswith("log4j-")
                    or f.name.startswith("stdout")
                    or f.name.startswith("stderr")):
                continue
            shutil.copy2(f, dst / f.name)
            dbx_files_saved += 1
            dbx_bytes_saved += f.stat().st_size

    # Update metadata. Keep id/sprint/share_hash/title/urls; bump timestamp;
    # record databricks snapshot.
    meta["regenerated_at"] = datetime.now().astimezone().isoformat(timespec="seconds")
    if dbx_files_saved:
        meta["databricks"] = {
            "files_saved": dbx_files_saved,
            "bytes_saved": dbx_bytes_saved,
        }
    (report_dir / "metadata.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")

    print()
    print(f"Wrote: {index_path}  ({index_path.stat().st_size:,} bytes)")
    if dbx_files_saved:
        print(f"Persisted {dbx_files_saved} Databricks log files ({dbx_bytes_saved:,} bytes) under {report_dir}/databricks_logs/")
    print()
    print("===== NEW REPORT PASSWORD (save this -- shown only once) =====")
    print(f"  {password}")
    print("==============================================================")
    print(f"URL is unchanged: /r/{args.share_hash}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
