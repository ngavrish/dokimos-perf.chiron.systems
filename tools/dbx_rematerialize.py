from __future__ import annotations

import json
import os
import shutil
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import spa

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FIX = os.path.join(ROOT, "reports", "_dbx_fixtures")
MANIFEST = os.path.join(FIX, "manifest.json")
with open(MANIFEST) as manifest_file:
    manifest = json.load(manifest_file)
# wipe existing (collided) pipeline dirs; keep manifest.json + run.log
for d in os.listdir(FIX):
    entry_path = os.path.join(FIX, d)
    if os.path.isdir(entry_path):
        shutil.rmtree(entry_path, ignore_errors=True)
for manifest_entry in manifest:
    if manifest_entry.get("status") != "ok":
        continue
    env = manifest_entry["env"]
    rid = int(manifest_entry["run_id"])
    client = spa.dbx_client(env)
    jid = client.jobs.get_run(run_id=rid).job_id
    download = spa.dbx_download_run_logs(env, rid)
    if not download.get("dir"):
        manifest_entry["status"] = "re-pull empty"
        print("EMPTY", env, manifest_entry["job_name"])
        continue
    safe = "".join(char if (char.isalnum() or char in "._-") else "_" for char in manifest_entry["job_name"])
    dest = os.path.join(FIX, f"{env}__{jid}__{safe}")
    shutil.rmtree(dest, ignore_errors=True)
    shutil.move(download["dir"], dest)
    manifest_entry["job_id"] = str(jid)
    manifest_entry["fixture_dir"] = os.path.relpath(dest, ROOT)
    print("OK", env, "job", jid, "->", os.path.basename(dest), download["total_bytes"]//1048576, "MB")
    with open(MANIFEST, "w") as manifest_file:
        json.dump(manifest, manifest_file, indent=2)
print("REMATERIALIZE DONE")
