"""Size-bounded gzip CSV storage for public Microsoft communications snapshots."""
from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile

MAX_BYTES = 40_000_000
MAX_GIT_BYTES = 95_000_000
FORMAT = "release-history-v1"


def partitioned(path: Path) -> bool:
    root = path.with_suffix("")
    if root.is_symlink() or (root.exists() and (path.exists() or not root.is_dir())):
        raise ValueError(f"Ambiguous history storage: {path}")
    return root.is_dir()


def manifest_for(path: Path) -> dict:
    """Fail closed on missing, reordered, extra, ambiguous or corrupt parts."""
    if not partitioned(path):
        raise ValueError(f"Missing partition directory for {path}")
    root = path.with_suffix("")
    index = root / "manifest.json"
    if not index.is_file() or index.is_symlink():
        raise ValueError(f"Missing history manifest: {index}")
    doc = json.loads(index.read_text(encoding="utf-8"))
    columns, parts = doc.get("Columns"), doc.get("Parts")
    if (doc.get("Format") != FORMAT or doc.get("Dataset") != path.stem or doc.get("Delimiter") != ","
            or not isinstance(columns, list) or not {"SnapshotDate", "RecordId", "ContentHash"} <= set(columns)
            or len(columns) != len(set(columns)) or not isinstance(parts, list) or not parts):
        raise ValueError(f"Invalid history manifest: {index}")
    total = 0
    expected = {"manifest.json"}
    for i, part in enumerate(parts, 1):
        name = f"part-{i:06d}.csv.gz"
        if part.get("File") != name or any(
            type(part.get(key)) is not int or part[key] <= 0
            for key in ("Bytes", "CsvBytes", "Rows")
        ) or max(part["Bytes"], part["CsvBytes"]) > MAX_BYTES:
            raise ValueError(f"Invalid history partition {i} in {index}")
        file = root / name
        if (file.is_symlink() or not file.is_file() or file.stat().st_size != part["Bytes"]
                or hashlib.sha256(file.read_bytes()).hexdigest() != part.get("Sha256")):
            raise ValueError(f"History checksum or size mismatch: {file}")
        total += part["Rows"]
        expected.add(name)
    if {p.name for p in root.iterdir()} != expected or total != doc.get("Rows"):
        raise ValueError(f"Inconsistent history inventory or totals: {index}")
    return doc


def open_part(file: Path, part: dict) -> io.StringIO:
    with gzip.open(file, "rb") as stream:
        raw = stream.read(part["CsvBytes"] + 1)
    if len(raw) != part["CsvBytes"]:
        raise ValueError(f"History CSV size mismatch: {file}")
    return io.StringIO(raw.decode("utf-8-sig"), newline="")


def iter_rows(path: Path, columns: list[str]):
    doc = manifest_for(path)
    if doc["Columns"] != columns:
        raise ValueError(f"History schema changed: {path}")
    csv.field_size_limit(max(csv.field_size_limit(), MAX_BYTES))
    for part in doc["Parts"]:
        file = path.with_suffix("") / part["File"]
        reader = csv.DictReader(open_part(file, part), delimiter=",", strict=True)
        if reader.fieldnames != columns:
            raise ValueError(f"History header mismatch: {file}")
        count = 0
        for row in reader:
            if None in row or None in row.values() or not row["RecordId"] or not row["ContentHash"] or not row["SnapshotDate"]:
                raise ValueError(f"Invalid history row in {file}")
            count += 1
            yield row
        if count != part["Rows"]:
            raise ValueError(f"History row count mismatch: {file}")


def write_parts(path: Path, columns: list[str], rows) -> None:
    """Stage complete CSV records, verify the round trip, then swap directories."""
    root = path.with_suffix("")
    previous = partitioned(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
        staged = Path(tmp) / root.name
        staged.mkdir()
        parts = []
        line = io.StringIO(newline="")
        writer = csv.DictWriter(line, fieldnames=columns, delimiter=",")
        writer.writeheader()
        header = line.getvalue().encode("utf-8-sig")
        buffer = bytearray(header)
        count = 0

        def flush():
            name = f"part-{len(parts) + 1:06d}.csv.gz"
            payload = gzip.compress(bytes(buffer), compresslevel=6, mtime=0)
            if len(payload) > MAX_BYTES:
                raise ValueError(f"Compressed history part exceeds {MAX_BYTES} bytes")
            (staged / name).write_bytes(payload)
            parts.append({"File": name, "Rows": count, "Bytes": len(payload),
                          "CsvBytes": len(buffer), "Sha256": hashlib.sha256(payload).hexdigest()})

        for row in rows:
            line.seek(0)
            line.truncate()
            writer.writerow(row)
            encoded = line.getvalue().encode("utf-8")
            # Leave room for deflate overhead even with incompressible data.
            if count and len(buffer) + len(encoded) > MAX_BYTES - min(MAX_BYTES // 100, 65536):
                flush()
                buffer = bytearray(header)
                count = 0
            if len(buffer) + len(encoded) > MAX_BYTES:
                raise ValueError(f"History record exceeds {MAX_BYTES} bytes: {path}")
            buffer.extend(encoded)
            count += 1
        if not count:
            raise ValueError(f"Refusing empty history: {path}")
        flush()
        doc = {"Format": FORMAT, "Dataset": path.stem, "Delimiter": ",", "Columns": columns,
               "Rows": sum(p["Rows"] for p in parts), "Parts": parts}
        (staged / "manifest.json").write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")
        for _ in iter_rows(Path(tmp) / path.name, columns):
            pass
        backup = Path(tmp) / "previous"
        if previous:
            root.replace(backup)
        try:
            staged.replace(root)
        except BaseException:
            if previous:
                backup.replace(root)
            raise
        if not previous:
            path.unlink(missing_ok=True)
        print(f"Verified {path.stem}: {doc['Rows']} snapshots in {len(parts)} gzip part(s)")


def check_staged() -> None:
    """Measure the blobs actually being committed, ignoring removed legacy files."""
    names = subprocess.check_output(["git", "diff", "--cached", "--name-only",
                                     "--diff-filter=ACMRT", "-z"]).split(b"\0")
    for raw in filter(None, names):
        name = os.fsdecode(raw)
        size = int(subprocess.check_output(["git", "cat-file", "-s", ":" + name]))
        limit = MAX_BYTES if name.startswith("data/history/") else MAX_GIT_BYTES
        if size > limit:
            raise ValueError(f"Refusing to publish {name}: {size} bytes exceeds {limit}")


if __name__ == "__main__":
    check_staged()
