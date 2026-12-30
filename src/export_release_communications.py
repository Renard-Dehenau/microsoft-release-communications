import csv
import hashlib
import io
import html
import json
import re
import sys
import time
import unicodedata

from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import pandas as pd
import requests

from bs4 import BeautifulSoup
from dateutil import parser as date_parser


if __package__:
    from . import history_partitions as partitions
else:
    import history_partitions as partitions


ROOT = Path(__file__).resolve().parent.parent

CONFIG_DIR = ROOT / "config"
RAW_DIR = ROOT / "data" / "raw"
NORMALIZED_DIR = ROOT / "data" / "normalized"
HISTORY_DIR = ROOT / "data" / "history"
REJECTED_DIR = ROOT / "data" / "rejected"
METADATA_DIR = ROOT / "data" / "metadata"

COMBINED_OUTPUT = (
    NORMALIZED_DIR
    / "microsoft-release-communications.csv"
)

M365_OUTPUT = (
    NORMALIZED_DIR
    / "m365-release-communications.csv"
)

AZURE_OUTPUT = (
    NORMALIZED_DIR
    / "azure-release-communications.csv"
)

HISTORY_OUTPUT = (
    HISTORY_DIR
    / "microsoft-release-communications-history.csv"
)

REJECTED_OUTPUT = (
    REJECTED_DIR
    / "rejected-records.csv"
)

METADATA_OUTPUT = (
    METADATA_DIR
    / "last-run.json"
)

SCHEMA_OUTPUT = (
    METADATA_DIR
    / "source-schema.json"
)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_string(value: datetime | None = None) -> str:
    current = value or utc_now()

    return current.strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )


def ensure_directories() -> None:
    for directory in [
        RAW_DIR,
        NORMALIZED_DIR,
        HISTORY_DIR,
        REJECTED_DIR,
        METADATA_DIR,
    ]:
        directory.mkdir(
            parents=True,
            exist_ok=True,
        )


def load_json(path: Path) -> dict[str, Any]:
    if not path.exists():
        raise FileNotFoundError(
            f"Configuration file not found: {path}"
        )

    return json.loads(
        path.read_text(encoding="utf-8")
    )


def write_json(
    path: Path,
    payload: Any,
) -> None:
    path.write_text(
        json.dumps(
            payload,
            ensure_ascii=False,
            indent=2,
            default=str,
        ),
        encoding="utf-8",
    )


def clean_text(value: Any) -> str | None:
    if value is None:
        return None

    if isinstance(value, float) and pd.isna(value):
        return None

    if isinstance(value, (dict, list)):
        value = json.dumps(
            value,
            ensure_ascii=False,
            separators=(",", ":"),
        )

    text = BeautifulSoup(
        str(value),
        "html.parser",
    ).get_text(" ")

    text = html.unescape(text)
    text = unicodedata.normalize("NFKC", text)
    text = re.sub(r"\s+", " ", text).strip()

    return text or None


def normalize_date(value: Any) -> str | None:
    if value is None:
        return None

    if isinstance(value, float) and pd.isna(value):
        return None

    text = str(value).strip()

    if not text:
        return None

    try:
        parsed = date_parser.parse(text)

        if parsed.tzinfo is None:
            parsed = parsed.replace(
                tzinfo=timezone.utc
            )
        else:
            parsed = parsed.astimezone(
                timezone.utc
            )

        return parsed.strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )

    except (
        ValueError,
        TypeError,
        OverflowError,
    ):
        return None


def calculate_days(
    date_value: str | None,
) -> int | None:
    if not date_value:
        return None

    parsed = date_parser.parse(date_value)

    return (
        parsed.date()
        - utc_now().date()
    ).days


def sha256_value(*values: Any) -> str:
    canonical = "|".join(
        str(value or "").strip().lower()
        for value in values
    )

    return hashlib.sha256(
        canonical.encode("utf-8")
    ).hexdigest()


def valid_https_url(value: str | None) -> bool:
    if not value:
        return False

    parsed = urlparse(value)

    return (
        parsed.scheme == "https"
        and bool(parsed.netloc)
    )


def get_by_path(
    source: Any,
    path: str,
) -> Any:
    current = source

    for part in path.split("."):
        if not isinstance(current, dict):
            return None

        if part not in current:
            return None

        current = current[part]

    return current


def first_value(
    record: dict[str, Any],
    aliases: list[str],
) -> Any:
    for alias in aliases:
        value = get_by_path(record, alias)

        if value is None:
            continue

        if isinstance(value, str):
            if not value.strip():
                continue

        if isinstance(value, list):
            if not value:
                continue

        return value

    return None


def list_to_text(value: Any) -> str | None:
    if value is None:
        return None

    if isinstance(value, list):
        output: list[str] = []

        for item in value:
            if isinstance(item, dict):
                preferred = (
                    item.get("name")
                    or item.get("Name")
                    or item.get("value")
                    or item.get("Value")
                )

                text = clean_text(
                    preferred if preferred is not None
                    else item
                )
            else:
                text = clean_text(item)

            if text and text not in output:
                output.append(text)

        return ";".join(output) or None

    return clean_text(value)


def candidate_record_lists(
    payload: Any,
) -> list[tuple[str, list[Any]]]:
    candidates: list[tuple[str, list[Any]]] = []

    if isinstance(payload, list):
        candidates.append(("$", payload))
        return candidates

    if not isinstance(payload, dict):
        return candidates

    preferred_keys = [
        "value",
        "items",
        "results",
        "data",
        "records",
        "messages",
        "releases",
        "updates",
    ]

    for key in preferred_keys:
        value = payload.get(key)

        if isinstance(value, list):
            candidates.append((key, value))

    for key, value in payload.items():
        if not isinstance(value, dict):
            continue

        for nested_key in preferred_keys:
            nested_value = value.get(nested_key)

            if isinstance(nested_value, list):
                candidates.append(
                    (
                        f"{key}.{nested_key}",
                        nested_value,
                    )
                )

    return candidates


def extract_records(
    payload: Any,
) -> tuple[str, list[dict[str, Any]]]:
    candidates = candidate_record_lists(payload)

    if not candidates:
        raise ValueError(
            "No record array found in API response."
        )

    for path, candidate in candidates:
        dictionary_records = [
            item
            for item in candidate
            if isinstance(item, dict)
        ]

        if dictionary_records:
            return path, dictionary_records

    raise ValueError(
        "Record arrays were found, but they "
        "contained no JSON objects."
    )


def download_source(
    source: dict[str, Any],
    request_config: dict[str, Any],
) -> tuple[Any, dict[str, Any]]:
    url = source["url"]

    if not valid_https_url(url):
        raise ValueError(
            f"Only HTTPS sources are permitted: {url}"
        )

    timeout = int(
        request_config.get(
            "timeout_seconds",
            90,
        )
    )

    maximum_retries = int(
        request_config.get(
            "maximum_retries",
            3,
        )
    )

    headers = {
        "Accept": "application/json",
        "User-Agent": request_config.get(
            "user_agent",
            "release-communications-export/1.0",
        ),
    }

    last_error: Exception | None = None

    for attempt in range(1, maximum_retries + 1):
        try:
            response = requests.get(
                url,
                headers=headers,
                timeout=timeout,
                allow_redirects=True,
            )

            response.raise_for_status()

            payload = response.json()

            metadata = {
                "ConfiguredUrl": url,
                "EffectiveUrl": response.url,
                "HttpStatus": response.status_code,
                "ContentType": response.headers.get(
                    "Content-Type"
                ),
                "ETag": response.headers.get("ETag"),
                "LastModified": (
                    response.headers.get(
                        "Last-Modified"
                    )
                ),
                "DownloadedAt": utc_string(),
            }

            return payload, metadata

        except (
            requests.RequestException,
            ValueError,
        ) as exception:
            last_error = exception

            if attempt < maximum_retries:
                time.sleep(2 ** (attempt - 1))

    raise RuntimeError(
        f"Download failed for {url}: {last_error}"
    )


def derive_lifecycle_stage(
    status: str | None,
    title: str | None,
    summary: str | None,
) -> str:
    value = " ".join(
        part
        for part in [
            status,
            title,
            summary,
        ]
        if part
    ).lower()

    patterns = [
        (
            "GENERAL_AVAILABILITY",
            [
                "general availability",
                "generally available",
                "available now",
            ],
        ),
        (
            "PUBLIC_PREVIEW",
            ["public preview"],
        ),
        (
            "PRIVATE_PREVIEW",
            ["private preview"],
        ),
        (
            "PREVIEW",
            ["preview"],
        ),
        (
            "RETIRING",
            [
                "retiring",
                "retirement",
                "will be retired",
            ],
        ),
        (
            "RETIRED",
            [
                "has been retired",
                "retired",
            ],
        ),
        (
            "DEPRECATED",
            [
                "deprecated",
                "deprecation",
            ],
        ),
        (
            "ROLLING_OUT",
            [
                "rolling out",
                "in development",
            ],
        ),
    ]

    for result, keywords in patterns:
        if any(
            keyword in value
            for keyword in keywords
        ):
            return result

    return "ANNOUNCED"


def derive_update_type(
    title: str | None,
    summary: str | None,
    category: str | None,
) -> str:
    value = " ".join(
        part
        for part in [
            title,
            summary,
            category,
        ]
        if part
    ).lower()

    patterns = [
        (
            "RETIREMENT",
            ["retire", "retirement"],
        ),
        (
            "DEPRECATION",
            ["deprecat"],
        ),
        (
            "SECURITY",
            [
                "security",
                "vulnerability",
                "cve-",
            ],
        ),
        (
            "MAINTENANCE",
            [
                "maintenance",
                "service update",
            ],
        ),
        (
            "PRICING",
            [
                "pricing",
                "price change",
            ],
        ),
        (
            "FEATURE",
            [
                "feature",
                "capability",
                "preview",
                "generally available",
            ],
        ),
    ]

    for result, keywords in patterns:
        if any(
            keyword in value
            for keyword in keywords
        ):
            return result

    return "OTHER"


def load_previous_records() -> dict[str, dict[str, Any]]:
    if not COMBINED_OUTPUT.exists():
        return {}

    dataframe = pd.read_csv(
        COMBINED_OUTPUT,
        dtype=str,
        keep_default_na=False,
    )

    result: dict[str, dict[str, Any]] = {}

    for _, row in dataframe.iterrows():
        record = row.to_dict()
        record_id = record.get("RecordId")

        if record_id:
            result[record_id] = record

    return result


def normalize_record(
    raw: dict[str, Any],
    source: dict[str, Any],
    aliases: dict[str, list[str]],
    schema_version: str,
    previous_records: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    source_id = clean_text(
        first_value(
            raw,
            aliases["source_id"],
        )
    )

    title = clean_text(
        first_value(
            raw,
            aliases["title"],
        )
    )

    summary = clean_text(
        first_value(
            raw,
            aliases["summary"],
        )
    )

    status = clean_text(
        first_value(
            raw,
            aliases["status"],
        )
    )

    product = clean_text(
        first_value(
            raw,
            aliases["product"],
        )
    )

    products = list_to_text(
        first_value(
            raw,
            aliases["products"],
        )
    )

    if not product and products:
        product = products.split(";")[0]

    category = clean_text(
        first_value(
            raw,
            aliases["category"],
        )
    )

    published_date = normalize_date(
        first_value(
            raw,
            aliases["published_date"],
        )
    )

    modified_date = normalize_date(
        first_value(
            raw,
            aliases["modified_date"],
        )
    )

    release_date = normalize_date(
        first_value(
            raw,
            aliases["release_date"],
        )
    )

    start_date = normalize_date(
        first_value(
            raw,
            aliases["start_date"],
        )
    )

    end_date = normalize_date(
        first_value(
            raw,
            aliases["end_date"],
        )
    )

    source_url = clean_text(
        first_value(
            raw,
            aliases["url"],
        )
    )

    platforms = list_to_text(
        first_value(
            raw,
            aliases["platforms"],
        )
    )

    cloud_instances = list_to_text(
        first_value(
            raw,
            aliases["cloud_instances"],
        )
    )

    tags = list_to_text(
        first_value(
            raw,
            aliases["tags"],
        )
    )

    identity = (
        source_id
        or source_url
        or "|".join(
            [
                title or "",
                published_date or "",
                release_date or "",
            ]
        )
    )

    record_id = sha256_value(
        source["source_system"],
        source["source_type"],
        identity,
    )

    extracted_at = utc_string()

    previous = previous_records.get(
        record_id,
        {},
    )

    lifecycle_stage = derive_lifecycle_stage(
        status=status,
        title=title,
        summary=summary,
    )

    update_type = derive_update_type(
        title=title,
        summary=summary,
        category=category,
    )

    raw_payload = json.dumps(
        raw,
        ensure_ascii=False,
        separators=(",", ":"),
        default=str,
    )

    record = {
        "RecordId": record_id,
        "SourceKey": source["source_key"],
        "SourceSystem": source["source_system"],
        "SourceType": source["source_type"],
        "SourceId": source_id,
        "Title": title,
        "Summary": summary,
        "Product": product,
        "Products": products,
        "Category": category,
        "Status": status,
        "LifecycleStage": lifecycle_stage,
        "UpdateType": update_type,
        "PublishedDate": published_date,
        "ModifiedDate": modified_date,
        "ReleaseDate": release_date,
        "StartDate": start_date,
        "EndDate": end_date,
        "DaysToRelease": calculate_days(
            release_date
        ),
        "DaysToEnd": calculate_days(
            end_date
        ),
        "ActionRequired": update_type in {
            "RETIREMENT",
            "DEPRECATION",
            "SECURITY",
        },
        "SecurityRelated": (
            update_type == "SECURITY"
        ),
        "Platforms": platforms,
        "CloudInstances": cloud_instances,
        "Tags": tags,
        "SourceUrl": source_url,
        "ApiUrl": source["url"],
        "FirstSeenAt": (
            previous.get("FirstSeenAt")
            or extracted_at
        ),
        "LastSeenAt": extracted_at,
        "SchemaVersion": schema_version,
        "ExtractedAt": extracted_at,
        "RawPayload": raw_payload,
    }

    content_hash = sha256_value(
        record["Title"],
        record["Summary"],
        record["Product"],
        record["Products"],
        record["Category"],
        record["Status"],
        record["LifecycleStage"],
        record["UpdateType"],
        record["PublishedDate"],
        record["ModifiedDate"],
        record["ReleaseDate"],
        record["StartDate"],
        record["EndDate"],
        record["Platforms"],
        record["CloudInstances"],
        record["Tags"],
    )

    return {
        "RecordId": record_id,
        "ContentHash": content_hash,
        **{
            key: value
            for key, value in record.items()
            if key != "RecordId"
        },
    }

def validate_record(
    record: dict[str, Any],
) -> list[str]:
    errors: list[str] = []

    if not record.get("RecordId"):
        errors.append("MISSING_RECORD_ID")

    if not record.get("Title"):
        errors.append("MISSING_TITLE")

    if not record.get("SourceKey"):
        errors.append("MISSING_SOURCE_KEY")

    if not valid_https_url(
        record.get("ApiUrl")
    ):
        errors.append("INVALID_API_URL")

    source_url = record.get("SourceUrl")

    if (
        source_url
        and not valid_https_url(source_url)
    ):
        errors.append("INVALID_SOURCE_URL")

    if not record.get("SchemaVersion"):
        errors.append(
            "MISSING_SCHEMA_VERSION"
        )

    return errors

def describe_schema(
    records: list[dict[str, Any]],
) -> dict[str, Any]:
    all_fields: set[str] = set()
    field_types: dict[str, set[str]] = {}

    for record in records:
        for key, value in record.items():
            all_fields.add(key)

            field_types.setdefault(
                key,
                set(),
            ).add(type(value).__name__)

    return {
        "RecordCount": len(records),
        "Fields": sorted(all_fields),
        "FieldTypes": {
            key: sorted(values)
            for key, values
            in sorted(field_types.items())
        },
    }


def write_csv(
    records: list[dict[str, Any]],
    path: Path,
) -> pd.DataFrame:
    dataframe = pd.DataFrame(records)

    if not dataframe.empty:
        dataframe = (
            dataframe
            .drop_duplicates(
                subset=["RecordId"],
                keep="last",
            )
            .sort_values(
                by=[
                    "SourceKey",
                    "PublishedDate",
                    "Title",
                ],
                ascending=[
                    True,
                    False,
                    True,
                ],
                na_position="last",
            )
        )

    dataframe.to_csv(
        path,
        index=False,
        encoding="utf-8",
        lineterminator="\n",
    )

    return dataframe


def update_history(current: pd.DataFrame) -> dict:
    """Preserve the latest observation per RecordId and UTC snapshot day."""
    if current.empty:
        raise ValueError("Refusing to publish an empty communications snapshot")
    snapshot = current.copy()
    snapshot.insert(0, "SnapshotDate", utc_now().date().isoformat())
    columns = list(snapshot.columns)
    csv.field_size_limit(max(csv.field_size_limit(), partitions.MAX_BYTES))
    records = {}

    def add(rows, *, existing):
        for row in rows:
            if (None in row or None in row.values() or not row["RecordId"]
                    or not row["SnapshotDate"] or not row["ContentHash"]):
                raise ValueError("Malformed communications history row")
            key = row["RecordId"], row["SnapshotDate"]
            if existing and key in records:
                raise ValueError("Duplicate daily snapshot in stored history")
            records[key] = row

    if partitions.partitioned(HISTORY_OUTPUT):
        add(partitions.iter_rows(HISTORY_OUTPUT, columns), existing=True)
    elif HISTORY_OUTPUT.is_file():
        with HISTORY_OUTPUT.open(encoding="utf-8-sig", newline="") as src:
            reader = csv.DictReader(src, strict=True)
            if reader.fieldnames != columns:
                raise ValueError("Unexpected communications history columns")
            add(reader, existing=True)
    elif METADATA_OUTPUT.exists():
        raise ValueError("Missing previous communications history. Restore the last verified export.")

    # Use pandas' CSV conversion for dates, booleans and empty values, as in the
    # current table. Keep old fields as text, including quoted JSON and line breaks.
    incoming = io.StringIO(snapshot.to_csv(index=False, lineterminator="\r\n"), newline="")
    add(csv.DictReader(incoming, strict=True), existing=False)
    partitions.write_parts(HISTORY_OUTPUT, columns, records.values())
    return partitions.manifest_for(HISTORY_OUTPUT)


def write_run_statistics(previous, current, rejected, started_at):
    """Report observed snapshot deltas; missing records are not withdrawals."""
    import os
    import uuid

    run_id = os.getenv("GITHUB_RUN_ID") or str(uuid.uuid4())
    attempt = os.getenv("GITHUB_RUN_ATTEMPT", "1")
    now = utc_string()
    new = {str(r["RecordId"]): r for r in current.to_dict(orient="records")}
    sources = sorted({str(r.get("SourceKey", "")) for r in list(previous.values()) + list(new.values()) + rejected} - {""})
    rows = []
    for source in ["ALL"] + sources:
        before = {k: v for k, v in previous.items() if source == "ALL" or v.get("SourceKey") == source}
        after = {k: v for k, v in new.items() if source == "ALL" or v.get("SourceKey") == source}
        common = before.keys() & after.keys()
        rejected_count = sum(source == "ALL" or r.get("SourceKey") == source for r in rejected)
        complete = rejected_count == 0
        changed = sum(str(before[k].get("ContentHash", "")) != str(after[k].get("ContentHash", "")) for k in common)
        rows.append({
            "RunId": run_id, "RunAttempt": attempt, "RunAtUtc": now,
            "StartedAtUtc": started_at, "SnapshotDate": now[:10], "SchemaVersion": "1.1",
            "CompletedAtUtc": now, "Repository": os.getenv("GITHUB_REPOSITORY"),
            "Dataset": "microsoft-release-communications",
            "ExtractionComplete": complete,
            "ReconciliationStatus": "SUCCESS" if complete else "INCOMPLETE_EXTRACTION",
            "Source": source, "PreviousRecords": len(before),
            "ExtractedUniqueRecords": len(after), "PublishedRecords": len(after),
            "InsertedRecords": len(after.keys() - before.keys()) if complete else None,
            "UpdatedRecords": changed if complete else None,
            "UnchangedRecords": len(common) - changed if complete else None,
            "RemovedFromSnapshotRecords": len(before.keys() - after.keys()) if complete else None,
            "PreservedNonObservedRecords": 0, "WithdrawnRecords": "",
            "RejectedRecords": rejected_count,
            "ExtractionErrors": 0,
            "RunStatus": "OK" if complete else "PARTIAL",
        })
    frame = pd.DataFrame(rows)
    current_path = METADATA_DIR / "release-communications-statistics.csv"
    history_path = METADATA_DIR / "release-communications-statistics-history.csv"
    previous_runs = pd.read_csv(history_path, dtype=str, keep_default_na=False) if history_path.exists() else pd.DataFrame()
    if not previous_runs.empty:
        previous_runs = previous_runs.loc[~((previous_runs["RunId"] == run_id) & (previous_runs["RunAttempt"] == attempt))]
    frame.to_csv(current_path, index=False, encoding="utf-8", lineterminator="\n")
    pd.concat([previous_runs, frame], ignore_index=True).to_csv(history_path, index=False, encoding="utf-8", lineterminator="\n")

def main() -> int:
    ensure_directories()

    started_at = utc_string()

    sources_config = load_json(
        CONFIG_DIR / "sources.json"
    )

    normalization_config = load_json(
        CONFIG_DIR / "normalization.json"
    )

    aliases = normalization_config[
        "field_aliases"
    ]

    schema_version = normalization_config.get(
        "schema_version",
        "1.0",
    )

    request_config = sources_config.get(
        "request",
        {},
    )

    previous_records = load_previous_records()

    accepted: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    source_metadata: list[dict[str, Any]] = []
    source_schemas: dict[str, Any] = {}

    for source in sources_config["sources"]:
        source_key = source["source_key"]

        payload, download_metadata = (
            download_source(
                source=source,
                request_config=request_config,
            )
        )

        raw_output = (
            RAW_DIR
            / f"{source_key.lower()}.json"
        )

        write_json(raw_output, payload)

        record_path, raw_records = (
            extract_records(payload)
        )

        source_schemas[source_key] = {
            "ApiUrl": source["url"],
            "RecordPath": record_path,
            **describe_schema(raw_records),
        }

        accepted_before = len(accepted)
        rejected_before = len(rejected)

        for raw_record in raw_records:
            try:
                normalized = normalize_record(
                    raw=raw_record,
                    source=source,
                    aliases=aliases,
                    schema_version=schema_version,
                    previous_records=previous_records,
                )

                errors = validate_record(
                    normalized
                )

                if errors:
                    rejected.append(
                        {
                            "RejectedAt": utc_string(),
                            "SourceKey": source_key,
                            "ErrorCodes": ";".join(
                                errors
                            ),
                            "RawRecord": json.dumps(
                                raw_record,
                                ensure_ascii=False,
                                separators=(",", ":"),
                                default=str,
                            ),
                        }
                    )
                else:
                    accepted.append(
                        normalized
                    )

            except Exception as exception:
                rejected.append(
                    {
                        "RejectedAt": utc_string(),
                        "SourceKey": source_key,
                        "ErrorCodes": (
                            "TRANSFORMATION_ERROR"
                        ),
                        "ErrorMessage": str(
                            exception
                        ),
                        "RawRecord": json.dumps(
                            raw_record,
                            ensure_ascii=False,
                            separators=(",", ":"),
                            default=str,
                        ),
                    }
                )

        source_metadata.append(
            {
                "SourceKey": source_key,
                "ApiUrl": source["url"],
                "RecordPath": record_path,
                "RawRecordCount": len(
                    raw_records
                ),
                "AcceptedRecordCount": (
                    len(accepted)
                    - accepted_before
                ),
                "RejectedRecordCount": (
                    len(rejected)
                    - rejected_before
                ),
                **download_metadata,
            }
        )

    # Do not publish a combined snapshot if an entire configured source is missing.
    expected_sources = {source["source_key"] for source in sources_config["sources"]}
    observed_sources = {record["SourceKey"] for record in accepted}
    if expected_sources - observed_sources:
        raise RuntimeError("No valid records for required sources: " + ", ".join(sorted(expected_sources - observed_sources)))

    combined_dataframe = write_csv(
        accepted,
        COMBINED_OUTPUT,
    )

    m365_records = [
        record
        for record in accepted
        if record["SourceKey"] == "M365"
    ]

    azure_records = [
        record
        for record in accepted
        if record["SourceKey"] == "AZURE"
    ]

    write_csv(
        m365_records,
        M365_OUTPUT,
    )

    write_csv(
        azure_records,
        AZURE_OUTPUT,
    )

    history = update_history(combined_dataframe)
    write_run_statistics(previous_records, combined_dataframe, rejected, started_at)

    pd.DataFrame(rejected).to_csv(
        REJECTED_OUTPUT,
        index=False,
        encoding="utf-8",
        lineterminator="\n",
    )

    write_json(
        SCHEMA_OUTPUT,
        source_schemas,
    )

    metadata = {
        "Pipeline": (
            "microsoft-release-communications"
        ),
        "StartedAt": started_at,
        "CompletedAt": utc_string(),
        "SchemaVersion": schema_version,
        "TotalAcceptedRecords": len(
            accepted
        ),
        "TotalRejectedRecords": len(
            rejected
        ),
        "CombinedOutput": str(
            COMBINED_OUTPUT.relative_to(ROOT)
        ),
        "M365Output": str(
            M365_OUTPUT.relative_to(ROOT)
        ),
        "AzureOutput": str(
            AZURE_OUTPUT.relative_to(ROOT)
        ),
        "HistoryOutput": (HISTORY_OUTPUT.with_suffix("") / "manifest.json").relative_to(ROOT).as_posix(),
        "HistoryRows": history["Rows"],
        "HistoryParts": len(history["Parts"]),
        "PublishedRecords": len(combined_dataframe),
        "Sources": source_metadata,
    }

    write_json(
        METADATA_OUTPUT,
        metadata,
    )

    print(
        json.dumps(
            metadata,
            ensure_ascii=False,
            indent=2,
        )
    )

    if not accepted:
        print(
            "No valid records were produced.",
            file=sys.stderr,
        )
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())