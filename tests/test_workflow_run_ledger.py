"""Offline tests for the SQL workflow ledger."""
import csv
import io
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import record_workflow_run as ledger


def test_workflow_ledger_is_idempotent_and_preserves_old_runs():
    row = {k: "example" for k in ledger.KEY}
    row.update(RunId="100", RunAttempt="1", RunStatus="FAILED")
    data = ledger.merge_ledger(b"", row)
    data = ledger.merge_ledger(data, dict(row, RunStatus="SUCCESS"))
    data = ledger.merge_ledger(data, dict(row, RunAttempt="2"))
    records = list(csv.DictReader(io.StringIO(data.decode("utf-8-sig")), delimiter=";"))
    assert len(records) == 2
    assert records[0]["RunStatus"] == "SUCCESS"
    assert records[1]["RunAttempt"] == "2"
    assert records[1]["PublishedRecords"] == ""


def test_workflow_ledger_refuses_unknown_schema():
    with pytest.raises(ValueError, match="schema"):
        ledger.merge_ledger(b"unknown;schema\n1;2\n", {})


def test_failed_job_does_not_claim_publication(tmp_path, monkeypatch):
    for k, v in {"GITHUB_RUN_ID": "100", "GITHUB_RUN_ATTEMPT": "1",
                 "GITHUB_REPOSITORY": "owner/repo", "GITHUB_WORKFLOW": "export",
                 "GITHUB_JOB": "job", "GITHUB_SERVER_URL": "https://github.com",
                 "GITHUB_SHA": "abc"}.items():
        monkeypatch.setenv(k, v)
    metrics = tmp_path / "metrics.csv"
    metrics.write_text("RunId;RunAttempt;RunStatus;PublishedRecords;OutputFileHash\n100;1;SUCCESS;4;hash\n")
    row = ledger.build_row("dataset", "failure", metrics)
    assert row["RunStatus"] == "FAILED"
    assert row["PublishedRecords"] is None
    assert row["OutputFileHash"] is None
    assert row["ReconciliationStatus"] == "FAILED"
