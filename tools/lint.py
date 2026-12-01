#!/usr/bin/env python3
import argparse
import json
import re
import shutil
import subprocess
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BASELINE = ROOT / "lint-baseline.json"
MYPY_CODE = re.compile(r": error: .*\[([a-z0-9-]+)\]$")


def tool(executable: str) -> str:
    executable_path = shutil.which(executable)
    if executable_path is None:
        sys.exit(f"lint REFUSED: {executable} is not installed (pip install -r tools/lint-requirements.txt)")
    return executable_path


def ruff_counts() -> Counter[str]:
    run = subprocess.run([tool("ruff"), "check", "--output-format", "json", "--no-cache", "."],
                         capture_output=True, text=True, cwd=ROOT, check=False)
    return Counter("ruff-" + (violation.get("code") or "syntax") for violation in json.loads(run.stdout or "[]"))


def mypy_counts() -> Counter[str]:
    run = subprocess.run([tool("mypy")], capture_output=True, text=True, cwd=ROOT, check=False)
    counts: Counter[str] = Counter()
    for report_line in run.stdout.splitlines():
        match = MYPY_CODE.search(report_line)
        if match:
            counts["mypy-" + match.group(1)] += 1
        elif ": error: " in report_line:
            counts["mypy-other"] += 1
    if run.returncode not in (0, 1):
        print(run.stdout + run.stderr)
        sys.exit("lint REFUSED: mypy did not run")
    return counts


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--baseline", action="store_true")
    arguments = parser.parse_args()
    current = ruff_counts() + mypy_counts()
    if arguments.baseline:
        BASELINE.write_text(json.dumps(dict(sorted(current.items())), indent=2) + "\n")
        print(f"baseline written: {sum(current.values())} findings in {len(current)} rules")
        return 0
    recorded = json.loads(BASELINE.read_text()) if BASELINE.exists() else {}
    grew = {rule: (recorded.get(rule, 0), count) for rule, count in current.items() if count > recorded.get(rule, 0)}
    shrank = {rule: (before, current.get(rule, 0)) for rule, before in recorded.items() if current.get(rule, 0) < before}
    for rule, (before, after) in sorted(grew.items()):
        print(f"  WORSE   {rule}: {before} -> {after}")
    for rule, (before, after) in sorted(shrank.items()):
        print(f"  better  {rule}: {before} -> {after}")
    if grew:
        print("LINT RED: the debt grew. Fix the new findings; run `ruff check .` and `mypy` to see them.")
        return 1
    if shrank:
        print("LINT RED: the debt fell. Record it: python3 tools/lint.py --baseline, and commit lint-baseline.json.")
        return 1
    print(f"LINT GREEN: {sum(current.values())} findings, none new")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
