"""Persist SQL-ready workflow outcomes without Actions artifacts or cache.

Use an isolated Git index: only the outcome CSV is committed, never unvalidated
export files in the runner workspace. Non-fast-forward updates are retried.
"""
from __future__ import annotations

import argparse
import csv
import io
import os
import re
import subprocess
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

FIELDS = [
    "RunId", "RunAttempt", "Repository", "Workflow", "Job", "Dataset",
    "RunStatus", "RecordedAtUtc", "RunUrl", "CommitSha", "SchemaVersion",
    "StartedAtUtc", "CompletedAtUtc", "DurationSeconds", "RawRecords",
    "ExtractedUniqueRecords", "PublishedRecords", "RejectedRecords", "WarningCount",
    "ErrorCount", "ExtractionComplete", "ReconciliationStatus", "OutputFileSizeBytes",
    "OutputFileHash",
]
KEY = ("Repository", "Workflow", "Job", "Dataset", "RunId", "RunAttempt")
METRICS = FIELDS[11:]


def merge_ledger(previous: bytes, row: dict) -> bytes:
    rows = []
    if previous:
        reader = csv.DictReader(io.StringIO(previous.decode("utf-8-sig")), delimiter=";")
        if reader.fieldnames != FIELDS:
            raise ValueError("Unexpected workflow ledger schema; refusing overwrite")
        rows = list(reader)
        if any(None in r or any(v is None for v in r.values()) for r in rows):
            raise ValueError("Malformed workflow ledger; refusing overwrite")
    key = tuple(str(row.get(k, "")) for k in KEY)
    rows = [r for r in rows if tuple(r[k] for k in KEY) != key]
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=FIELDS, delimiter=";", lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows + [row])
    return ("\ufeff" + output.getvalue()).encode("utf-8")


def build_row(dataset: str, status: str, metrics_file: Path | None = None) -> dict:
    run = os.environ["GITHUB_RUN_ID"]
    attempt = os.environ["GITHUB_RUN_ATTEMPT"]
    repo = os.environ["GITHUB_REPOSITORY"]
    status = status.upper()
    if status not in {"SUCCESS", "FAILURE", "CANCELLED"}:
        raise ValueError("Unknown workflow status")
    row = {
        "RunId": run, "RunAttempt": attempt, "Repository": repo,
        "Workflow": os.environ["GITHUB_WORKFLOW"], "Job": os.environ["GITHUB_JOB"],
        "Dataset": dataset, "RunStatus": "FAILED" if status == "FAILURE" else status,
        "RecordedAtUtc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "RunUrl": f"{os.environ['GITHUB_SERVER_URL']}/{repo}/actions/runs/{run}",
        "CommitSha": os.environ["GITHUB_SHA"], "SchemaVersion": "1.0",
    }
    if metrics_file and metrics_file.is_file():
        with metrics_file.open(encoding="utf-8-sig", newline="") as stream:
            sample = stream.read(4096)
            stream.seek(0)
            delimiter = ";" if sample.splitlines()[0].count(";") > sample.splitlines()[0].count(",") else ","
            candidates = [r for r in csv.DictReader(stream, delimiter=delimiter)
                          if r.get("RunId") == run and r.get("RunAttempt") == attempt]
        selected = next((r for r in candidates if r.get("Source") == "ALL"), None)
        if selected is None and len(candidates) == 1:
            selected = candidates[0]
        if selected and (status == "SUCCESS" or selected.get("RunStatus") == "FAILED"):
            row.update({k: selected[k] for k in METRICS if k in selected})
    if status != "SUCCESS":
        # A failed job is not evidence that a validated dataset was published.
        for key in ("PublishedRecords", "OutputFileSizeBytes", "OutputFileHash"):
            row[key] = None
        row["ReconciliationStatus"] = "FAILED"
    return row


def git(*args: str, data: bytes | None = None, env: dict | None = None) -> bytes:
    return subprocess.check_output(["git", *args], input=data, env=env)


def publish(dataset: str, row: dict) -> None:
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]*", dataset):
        raise ValueError("Invalid dataset slug")
    path = f"data/metadata/workflow-runs/{dataset}-workflow-runs.csv"
    for attempt in range(3):
        git("fetch", "--no-tags", "origin", "refs/heads/main")
        base = git("rev-parse", "FETCH_HEAD").decode().strip()
        exists = bool(git("ls-tree", "--name-only", base, "--", path).strip())
        previous = git("show", f"{base}:{path}") if exists else b""
        payload = merge_ledger(previous, row)
        with tempfile.TemporaryDirectory() as temp:
            env = dict(os.environ, GIT_INDEX_FILE=str(Path(temp) / "index"))
            git("read-tree", base, env=env)
            blob = git("hash-object", "-w", "--stdin", data=payload, env=env).decode().strip()
            git("update-index", "--add", "--cacheinfo", f"100644,{blob},{path}", env=env)
            tree = git("write-tree", env=env).decode().strip()
            commit = git("-c", "user.name=github-actions[bot]", "-c",
                         "user.email=41898282+github-actions[bot]@users.noreply.github.com",
                         "commit-tree", tree, "-p", base, "-m",
                         f"metadata: record {dataset} workflow outcome", env=env).decode().strip()
            result = subprocess.run(["git", "push", "origin", f"{commit}:refs/heads/main"], check=False)
            if result.returncode == 0:
                return
        if attempt < 2:
            time.sleep(5)
    raise RuntimeError("Could not publish workflow ledger after three attempts")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--status", required=True)
    parser.add_argument("--metrics-file", type=Path)
    args = parser.parse_args()
    publish(args.dataset, build_row(args.dataset, args.status, args.metrics_file))


if __name__ == "__main__":
    main()
