"""Offline checks for public daily snapshots."""
import csv
from datetime import datetime, timezone
import shutil

import pandas as pd
import pytest

from src import export_release_communications as export
from src import history_partitions as hp


def configure(tmp_path, monkeypatch):
    path = tmp_path / "microsoft-release-communications-history.csv"
    monkeypatch.setattr(export, "HISTORY_OUTPUT", path)
    monkeypatch.setattr(export, "METADATA_OUTPUT", tmp_path / "last-run.json")
    monkeypatch.setattr(export, "utc_now", lambda: datetime(2026, 12, 30, tzinfo=timezone.utc))
    return path


def test_daily_snapshot_replay_and_corruption(tmp_path, monkeypatch):
    path = configure(tmp_path, monkeypatch)
    current = pd.DataFrame([{"RecordId": str(i), "ContentHash": f"v{i}",
                             "Title": 'é, "quoted"\n' + "文" * 50} for i in range(6)])
    old = current.copy()
    old.insert(0, "SnapshotDate", "2026-12-29")
    old.to_csv(path, index=False)
    monkeypatch.setattr(hp, "MAX_BYTES", 500)
    doc = export.update_history(current)
    assert not path.exists()
    assert len(doc["Parts"]) > 1
    assert doc["Rows"] == 12
    assert doc == export.update_history(current)
    current.loc[1, "ContentHash"] = "changed"
    assert export.update_history(current)["Rows"] == 12
    rows = list(hp.iter_rows(path, list(old.columns)))
    assert rows[:6] == old.to_dict(orient="records")
    assert rows[7]["ContentHash"] == "changed"
    file = path.with_suffix("") / doc["Parts"][0]["File"]
    file.write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="checksum"):
        export.update_history(current)


def test_failed_migration_retains_legacy(tmp_path, monkeypatch):
    path = configure(tmp_path, monkeypatch)
    original = b"SnapshotDate,RecordId,ContentHash\n2026-12-29,a,old\n"
    path.write_bytes(original)
    monkeypatch.setattr(hp, "MAX_BYTES", 200)
    with pytest.raises(ValueError, match="exceeds"):
        export.update_history(pd.DataFrame([{"RecordId": "a", "ContentHash": "x" * 500}]))
    assert path.read_bytes() == original
    assert not path.with_suffix("").exists()


def test_committed_legacy_snapshot_round_trip(tmp_path, monkeypatch):
    """During migration, compare every original field using a disposable copy."""
    legacy = export.HISTORY_OUTPUT
    if not legacy.is_file():
        if hp.partitioned(legacy):
            doc = hp.manifest_for(legacy)
            assert sum(1 for _ in hp.iter_rows(legacy, doc["Columns"])) == doc["Rows"]
        return
    path = configure(tmp_path, monkeypatch)
    shutil.copyfile(legacy, path)
    csv.field_size_limit(hp.MAX_BYTES)
    with legacy.open(encoding="utf-8-sig", newline="") as src:
        reader = csv.DictReader(src, strict=True)
        old = list(reader)
    current = pd.read_csv(export.COMBINED_OUTPUT, dtype=str, keep_default_na=False)
    monkeypatch.setattr(export, "utc_now", lambda: datetime(2099, 1, 1, tzinfo=timezone.utc))
    doc = export.update_history(current)
    assert doc["Rows"] == len(old) + len(current)
    result = hp.iter_rows(path, list(reader.fieldnames))
    for row in old:
        assert next(result) == row
    assert sum(1 for _ in result) == len(current)
