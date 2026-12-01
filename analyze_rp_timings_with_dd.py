#!/usr/bin/env python3
"""Backwards-compatible shim.

The real implementation lives in the ``rp_perf_report`` package -- this file
is preserved so muscle-memory invocations of the old script name keep
working unchanged.

Equivalent invocations:

    python3 ~/work/rp_perf_report/analyze_rp_timings_with_dd.py "<urls>"
    cd ~/work && python3 -m rp_perf_report "<urls>"

See ``README.md`` for full docs (env vars, AES-256-GCM gate, multi-launch
tabbed comparison, etc.).
"""
import os
import sys

# This file lives *inside* the rp_perf_report package directory. To import the
# package by its top-level name we add the package's parent directory (~/work,
# or wherever the package was placed) to sys.path.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from rp_perf_report.analyzer import main as _main


def _run() -> None:
    _main()


if __name__ == "__main__":
    _run()
