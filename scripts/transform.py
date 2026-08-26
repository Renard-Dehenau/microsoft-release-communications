#!/usr/bin/env python3
"""Download, normalize, validate, and publish Microsoft Release Communications data.

Sources:
- https://www.microsoft.com/releasecommunications/api/v2/M365
- https://www.microsoft.com/releasecommunications/api/v2/azure

Outputs are designed for Power BI:
- data/releasecommunications.csv
- data/releasecommunications_history.csv
- data/releasecommunications_rejected.csv
- data/pipeline_statistics.csv
- data/pipeline_statistics_history.csv
- data/pipeline_warnings.csv
- data/transform.log

Requirements:
    pip install pandas requests python-dateutil
"""

from __future__ import annotations

import hashlib
import html
import json
import logging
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
from dateutil import parser as date_parser


# -----------------------------------------------------------------------------
# CONFIGURATION
# -----------------------------------------------------------------------------

M365_URL = "https://www.microsoft.com/releasecommunications/api/v2/M365"
AZURE_URL = "https://www.microsoft.com/releasecommunications/api/v2/azure"

OUTPUT_DIR = Path("data")
NORMALIZED_FILE = OUTPUT_DIR / "releasecommunications.csv"
HISTORY_FILE = OUTPUT_DIR / "releasecommunications_history.csv"
REJECTED_FILE = OUTPUT_DIR / "releasecommunications_rejected.csv"
STATISTICS_FILE = OUTPUT_DIR / "pipeline_statistics.csv"
STATISTICS_HISTORY_FILE = OUTPUT_DIR / "pipeline_statistics_history.csv"
WARNINGS_FILE = OUTPUT_DIR / "pipeline_warnings.csv"
LOG_FILE = OUTPUT_DIR / "transform.log"

SCHEMA_VERSION = "1.0"
REQUEST_TIMEOUT_SECONDS = 60
REQUEST_RETRIES = 3
RETRY_BACKOFF_SECONDS = 3

# Hard-fail thresholds.
MAX_REJECTION_RATE = 0.05
MAX_MISSING_TITLE_RATE = 0.00
MAX_MISSING_RELEASE_DATE_RATE = 0.15

# Warning thresholds.
MAX_MISSING_URL_WARNING_RATE = 0.10
MAX_DATASET_SIZE_CHANGE_WARNING_RATE = 0.50
REJECTED_INCREASE_WARNING_RATE = 0.00

OUTPUT_COLUMNS = [
    "RecordId",
    "ReleaseId",
    "Source",
    "Workload",
    "Product",
    "Service",
    "Category",
    "ReleaseType",
    "ReleaseStatus",
    "Title",
    "Description",
    "PublishedDate",
    "LastModifiedDate",
    "ImpactLevel",
    "ActionRequired",
    "Url",
    "SnapshotDate",
    "IngestedAtUtc",
    "ContentHash",
    "SchemaVersion",
]


# -----------------------------------------------------------------------------
# LOGGING
# -----------------------------------------------------------------------------


def configure_logging() -> logging.Logger:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger("releasecommunications")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    logger.propagate = False

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    )

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)

    file_handler = logging.FileHandler(LOG_FILE, encoding="utf-8")
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    return logger


LOGGER = configure_logging()
PIPELINE_WARNINGS: list[dict[str, str]] = []


def add_warning(code: str, message: str) -> None:
    LOGGER.warning("%s | %s", code, message)
    PIPELINE_WARNINGS.append(
        {
            "WarningAtUtc": utc_now_iso(),
            "WarningCode": code,
            "WarningMessage": message,
        }
    )


# -----------------------------------------------------------------------------
# GENERIC HELPERS
# -----------------------------------------------------------------------------


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_now_iso() -> str:
    return utc_now().strftime("%Y-%m-%dT%H:%M:%SZ")


def snapshot_date() -> str:
    return utc_now().strftime("%Y-%m-%d")


def first_non_empty(item: dict[str, Any], keys: list[str]) -> Any:
    for key in keys:
        value = item.get(key)
        if value is not None and str(value).strip() != "":
            return value
    return None


def clean_text(value: Any) -> str | None:
    if value is None:
        return None

    text = str(value)
    text = re.sub(r"<[^>]+>", " ", text)
    text = html.unescape(text)
    text = unicodedata.normalize("NFKC", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text or None


def normalize_date(value: Any) -> str | None:
    if value is None or str(value).strip() == "":
        return None

    try:
        parsed = date_parser.parse(str(value))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        else:
            parsed = parsed.astimezone(timezone.utc)
        return parsed.strftime("%Y-%m-%dT%H:%M:%SZ")
    except (ValueError, TypeError, OverflowError):
        return None


def make_hash(*values: Any) -> str:
    payload = "|".join(str(value or "").strip().lower() for value in values)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def valid_https_url(value: Any) -> bool:
    if value is None or str(value).strip() == "":
        return False
    parsed = urlparse(str(value).strip())
    return parsed.scheme == "https" and bool(parsed.netloc)


def normalize_multi_value(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, list):
        cleaned = [clean_text(entry) for entry in value]
        return ";".join(entry for entry in cleaned if entry) or None
    if isinstance(value, dict):
        return json.dumps(value, ensure_ascii=False, sort_keys=True)
    return clean_text(value)


# -----------------------------------------------------------------------------
# DOWNLOAD AND FEED EXTRACTION
# -----------------------------------------------------------------------------


def get_json(url: str, source: str) -> Any:
    headers = {
        "Accept": "application/json",
        "User-Agent": "EUC-ReleaseCommunications-Pipeline/1.0",
    }

    last_error: Exception | None = None
    for attempt in range(1, REQUEST_RETRIES + 1):
        try:
            LOGGER.info("Downloading %s feed, attempt %s/%s", source, attempt, REQUEST_RETRIES)
            response = requests.get(url, headers=headers, timeout=REQUEST_TIMEOUT_SECONDS)
            response.raise_for_status()
            payload = response.json()
            LOGGER.info(
                "%s feed downloaded successfully, HTTP %s, %s bytes",
                source,
                response.status_code,
                len(response.content),
            )
            return payload
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            LOGGER.error("%s feed download failed on attempt %s: %s", source, attempt, exc)
            if attempt < REQUEST_RETRIES:
                time.sleep(RETRY_BACKOFF_SECONDS * attempt)

    raise RuntimeError(f"Unable to retrieve or parse {source} endpoint: {last_error}")


def extract_items(payload: Any, source: str) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        items = payload
    elif isinstance(payload, dict):
        candidate_keys = ["value", "items", "releases", "results", "data"]
        items = None
        for key in candidate_keys:
            if isinstance(payload.get(key), list):
                items = payload[key]
                break
        if items is None:
            raise RuntimeError(
                f"{source} endpoint returned JSON, but no supported record array was found. "
                f"Top-level keys: {sorted(payload.keys())}"
            )
    else:
        raise RuntimeError(
            f"{source} endpoint returned an unsupported JSON type: {type(payload).__name__}"
        )

    dictionary_items = [item for item in items if isinstance(item, dict)]
    non_dictionary_count = len(items) - len(dictionary_items)
    if non_dictionary_count:
        add_warning(
            "NON_OBJECT_RECORDS",
            f"{source} feed contained {non_dictionary_count} records that were not JSON objects.",
        )
    return dictionary_items


# -----------------------------------------------------------------------------
# NORMALIZATION AND BUSINESS RULES
# -----------------------------------------------------------------------------


def derive_release_type(title: str | None, description: str | None) -> str:
    text = f"{title or ''} {description or ''}".lower()
    if "retire" in text:
        return "RETIREMENT"
    if "deprecat" in text:
        return "DEPRECATION"
    if "security" in text or "vulnerability" in text:
        return "SECURITY"
    if "roadmap" in text:
        return "ROADMAP"
    if "generally available" in text or "general availability" in text:
        return "FEATURE"
    if "preview" in text or "feature" in text:
        return "FEATURE"
    return "SERVICE_CHANGE"


def derive_release_status(item: dict[str, Any], title: str | None) -> str:
    explicit_status = clean_text(
        first_non_empty(item, ["status", "releaseStatus", "state"])
    )
    if explicit_status:
        return explicit_status.upper().replace(" ", "_")

    text = (title or "").lower()
    if "retired" in text:
        return "RETIRED"
    if "updated" in text:
        return "UPDATED"
    return "NEW"


def derive_action_required(release_type: str) -> bool:
    return release_type in {"RETIREMENT", "DEPRECATION", "SECURITY"}


def normalize_item(item: dict[str, Any], source: str) -> dict[str, Any]:
    title = clean_text(
        first_non_empty(item, ["title", "Title", "name", "Name"])
    )
    description = clean_text(
        first_non_empty(
            item,
            ["description", "Description", "content", "summary", "details"],
        )
    )
    published_date = normalize_date(
        first_non_empty(
            item,
            [
                "publishedDate",
                "PublishedDate",
                "releaseDate",
                "ReleaseDate",
                "startDate",
                "createdDate",
                "createdDateTime",
            ],
        )
    )
    last_modified_date = normalize_date(
        first_non_empty(
            item,
            [
                "lastModifiedDate",
                "LastModifiedDate",
                "modifiedDate",
                "updatedDate",
                "lastModifiedDateTime",
            ],
        )
    )
    url = clean_text(
        first_non_empty(item, ["url", "Url", "link", "Link", "webUrl"])
    )
    source_release_id = clean_text(
        first_non_empty(
            item,
            ["id", "Id", "releaseId", "ReleaseId", "messageId", "uid"],
        )
    )

    identity_seed = source_release_id or url or f"{title}|{published_date}"
    release_id = source_release_id or make_hash(source, identity_seed)
    record_id = make_hash(source, release_id)
    release_type = derive_release_type(title, description)

    record = {
        "RecordId": record_id,
        "ReleaseId": release_id,
        "Source": source,
        "Workload": normalize_multi_value(
            first_non_empty(item, ["workload", "Workload", "workloads"])
        ),
        "Product": normalize_multi_value(
            first_non_empty(item, ["product", "Product", "products"])
        ),
        "Service": normalize_multi_value(
            first_non_empty(item, ["service", "Service", "services"])
        ),
        "Category": normalize_multi_value(
            first_non_empty(item, ["category", "Category", "categories"])
        ),
        "ReleaseType": release_type,
        "ReleaseStatus": derive_release_status(item, title),
        "Title": title,
        "Description": description,
        "PublishedDate": published_date,
        "LastModifiedDate": last_modified_date,
        "ImpactLevel": clean_text(
            first_non_empty(item, ["impactLevel", "ImpactLevel", "impact"])
        ),
        "ActionRequired": derive_action_required(release_type),
        "Url": url,
        "SnapshotDate": snapshot_date(),
        "IngestedAtUtc": utc_now_iso(),
        "ContentHash": "",
        "SchemaVersion": SCHEMA_VERSION,
    }

    record["ContentHash"] = make_hash(
        record["Title"],
        record["Description"],
        record["Workload"],
        record["Product"],
        record["Service"],
        record["Category"],
        record["ReleaseType"],
        record["ReleaseStatus"],
        record["PublishedDate"],
        record["LastModifiedDate"],
        record["ImpactLevel"],
        record["ActionRequired"],
        record["Url"],
    )
    return record


def validate_record(record: dict[str, Any]) -> list[str]:
    errors: list[str] = []

    if not record.get("RecordId"):
        errors.append("MISSING_RECORD_ID")
    if not record.get("ReleaseId"):
        errors.append("MISSING_RELEASE_ID")
    if not record.get("Title"):
        errors.append("MISSING_TITLE")
    if not record.get("PublishedDate"):
        record["PublishedDate"] = record.get("LastModifiedDate")
    if record.get("Url") and not valid_https_url(record.get("Url")):
        record["Url"] = None

    return errors


def process_feed(
    source: str, payload: Any
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int]:
    raw_items = extract_items(payload, source)
    accepted: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []

    for index, item in enumerate(raw_items):
        try:
            normalized = normalize_item(item, source)
            errors = validate_record(normalized)
            if errors:
                rejected.append(
                    {
                        "RejectedAtUtc": utc_now_iso(),
                        "Source": source,
                        "SourceIndex": index,
                        "ErrorCodes": ";".join(errors),
                        "RawReleaseId": first_non_empty(
                            item, ["id", "Id", "releaseId", "ReleaseId"]
                        ),
                        "RawTitle": first_non_empty(
                            item, ["title", "Title", "name", "Name"]
                        ),
                        "RawPublishedDate": first_non_empty(
                            item,
                            [
                                "publishedDate",
                                "PublishedDate",
                                "releaseDate",
                                "ReleaseDate",
                                "startDate",
                            ],
                        ),
                        "RawUrl": first_non_empty(
                            item, ["url", "Url", "link", "Link", "webUrl"]
                        ),
                        "RawRecordJson": json.dumps(
                            item, ensure_ascii=False, sort_keys=True, default=str
                        ),
                    }
                )
            else:
                accepted.append(normalized)
        except Exception as exc:
            rejected.append(
                {
                    "RejectedAtUtc": utc_now_iso(),
                    "Source": source,
                    "SourceIndex": index,
                    "ErrorCodes": "TRANSFORMATION_ERROR",
                    "RawReleaseId": None,
                    "RawTitle": first_non_empty(
                        item, ["title", "Title", "name", "Name"]
                    ),
                    "RawPublishedDate": None,
                    "RawUrl": None,
                    "RawRecordJson": json.dumps(
                        item, ensure_ascii=False, sort_keys=True, default=str
                    ),
                    "Exception": str(exc),
                }
            )

    LOGGER.info(
        "%s processing completed: raw=%s, accepted=%s, rejected=%s",
        source,
        len(raw_items),
        len(accepted),
        len(rejected),
    )
    return accepted, rejected, len(raw_items)


# -----------------------------------------------------------------------------
# QUALITY CHECKS
# -----------------------------------------------------------------------------


def empty_value_mask(series: pd.Series) -> pd.Series:
    return series.isna() | series.astype(str).str.strip().eq("")


def require_columns(dataframe: pd.DataFrame, columns: list[str]) -> None:
    missing = [column for column in columns if column not in dataframe.columns]
    if missing:
        raise RuntimeError(f"Required output columns are missing: {', '.join(missing)}")


def read_previous_statistics() -> dict[str, Any] | None:
    if not STATISTICS_HISTORY_FILE.exists():
        return None
    try:
        previous = pd.read_csv(STATISTICS_HISTORY_FILE, sep=";", encoding="utf-8-sig")
        if previous.empty:
            return None
        return previous.iloc[-1].to_dict()
    except Exception as exc:
        add_warning(
            "PREVIOUS_STATISTICS_UNREADABLE",
            f"Previous statistics could not be read: {exc}",
        )
        return None


def run_quality_checks(
    combined_dataframe: pd.DataFrame,
    accepted: list[dict[str, Any]],
    rejected: list[dict[str, Any]],
    m365_records: list[dict[str, Any]],
    azure_records: list[dict[str, Any]],
    previous_statistics: dict[str, Any] | None,
) -> dict[str, Any]:
    if not m365_records:
        raise RuntimeError("M365 endpoint returned no valid records.")
    if not azure_records:
        raise RuntimeError("Azure endpoint returned no valid records.")
    if combined_dataframe.empty:
        raise RuntimeError("No records available after transformation.")

    require_columns(combined_dataframe, OUTPUT_COLUMNS)

    combined_dataframe["RecordId"] = (
        combined_dataframe["RecordId"].astype(str).str.strip()
    )
    combined_dataframe["ReleaseId"] = (
        combined_dataframe["ReleaseId"].astype(str).str.strip()
    )

    if empty_value_mask(combined_dataframe["RecordId"]).any():
        raise RuntimeError("Invalid or empty RecordId values found.")
    if empty_value_mask(combined_dataframe["ReleaseId"]).any():
        raise RuntimeError("Invalid or empty ReleaseId values found.")
    if not combined_dataframe["RecordId"].is_unique:
        duplicate_ids = combined_dataframe.loc[
            combined_dataframe["RecordId"].duplicated(keep=False), "RecordId"
        ].unique()
        raise RuntimeError(
            "RecordId is not unique. Duplicate examples: "
            + ", ".join(map(str, duplicate_ids[:10]))
        )

    business_duplicates = combined_dataframe.duplicated(
        subset=["Source", "ReleaseId"], keep=False
    )
    if business_duplicates.any():
        examples = (
            combined_dataframe.loc[business_duplicates, ["Source", "ReleaseId"]]
            .head(10)
            .astype(str)
            .agg("/".join, axis=1)
            .tolist()
        )
        raise RuntimeError(
            "Duplicate Source + ReleaseId detected. Examples: " + ", ".join(examples)
        )

    total_records = len(accepted) + len(rejected)
    rejection_rate = len(rejected) / total_records if total_records else 1.0
    if rejection_rate > MAX_REJECTION_RATE:
        raise RuntimeError(
            "Rejected record percentage is too high: " f"{rejection_rate:.2%}"
        )

    row_count = len(combined_dataframe)
    missing_title_count = int(empty_value_mask(combined_dataframe["Title"]).sum())
    missing_title_rate = missing_title_count / row_count
    if missing_title_rate > MAX_MISSING_TITLE_RATE:
        raise RuntimeError(
            f"Too many Title values are missing: {missing_title_rate:.2%}"
        )

    # Releasedatum-check: missing and unparsable values both count as missing.
    parsed_release_dates = pd.to_datetime(
        combined_dataframe["PublishedDate"], errors="coerce", utc=True
    )
    missing_release_date_count = int(parsed_release_dates.isna().sum())
    missing_release_date_rate = missing_release_date_count / row_count
    if missing_release_date_rate > MAX_MISSING_RELEASE_DATE_RATE:
        raise RuntimeError(
            "Too many PublishedDate/Releasedatum values are missing or invalid: "
            f"{missing_release_date_rate:.2%}"
        )

    missing_url_count = int(empty_value_mask(combined_dataframe["Url"]).sum())
    missing_url_rate = missing_url_count / row_count
    invalid_url_count = int(
        combined_dataframe["Url"].apply(
            lambda value: bool(value) and not valid_https_url(value)
        ).sum()
    )
    if missing_url_rate > MAX_MISSING_URL_WARNING_RATE:
        add_warning(
            "MISSING_URL_THRESHOLD",
            f"{missing_url_rate:.2%} of accepted records have no URL; warning threshold is "
            f"{MAX_MISSING_URL_WARNING_RATE:.2%}.",
        )
    if invalid_url_count:
        add_warning(
            "INVALID_ACCEPTED_URL",
            f"{invalid_url_count} accepted records contain a non-HTTPS or malformed URL.",
        )

    previous_count = 0
    previous_rejected_count = 0
    dataset_size_change_rate: float | None = None
    if previous_statistics:
        try:
            previous_count = int(previous_statistics.get("AcceptedRecords", 0) or 0)
            previous_rejected_count = int(
                previous_statistics.get("RejectedRecords", 0) or 0
            )
        except (TypeError, ValueError):
            previous_count = 0
            previous_rejected_count = 0

    if previous_count > 0:
        dataset_size_change_rate = abs(row_count - previous_count) / previous_count
        if dataset_size_change_rate > MAX_DATASET_SIZE_CHANGE_WARNING_RATE:
            add_warning(
                "DATASET_SIZE_CHANGE",
                f"Accepted record count changed by {dataset_size_change_rate:.2%} "
                f"versus the previous run ({previous_count} to {row_count}).",
            )

    if previous_statistics and len(rejected) > previous_rejected_count:
        add_warning(
            "REJECTED_COUNT_INCREASED",
            f"Rejected record count increased from {previous_rejected_count} to {len(rejected)}.",
        )

    statistics = {
        "RunAtUtc": utc_now_iso(),
        "SnapshotDate": snapshot_date(),
        "M365AcceptedRecords": len(m365_records),
        "AzureAcceptedRecords": len(azure_records),
        "AcceptedRecords": len(accepted),
        "RejectedRecords": len(rejected),
        "TotalProcessedRecords": total_records,
        "RejectionRate": round(rejection_rate, 6),
        "MissingTitleCount": missing_title_count,
        "MissingTitleRate": round(missing_title_rate, 6),
        "MissingReleaseDateCount": missing_release_date_count,
        "MissingReleaseDateRate": round(missing_release_date_rate, 6),
        "MissingUrlCount": missing_url_count,
        "MissingUrlRate": round(missing_url_rate, 6),
        "InvalidUrlCount": invalid_url_count,
        "PreviousAcceptedRecords": previous_count,
        "DatasetSizeChangeRate": (
            round(dataset_size_change_rate, 6)
            if dataset_size_change_rate is not None
            else None
        ),
        "WarningCount": len(PIPELINE_WARNINGS),
        "SchemaVersion": SCHEMA_VERSION,
    }
    return statistics


# -----------------------------------------------------------------------------
# OUTPUT
# -----------------------------------------------------------------------------


def write_csv_atomic(
    dataframe: pd.DataFrame,
    destination: Path,
    columns: list[str] | None = None,
) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_suffix(destination.suffix + ".tmp")

    output = dataframe.copy()
    if columns is not None:
        for column in columns:
            if column not in output.columns:
                output[column] = None
        output = output[columns]

    output.to_csv(
        temporary,
        index=False,
        sep=";",
        encoding="utf-8-sig",
        lineterminator="\n",
    )
    temporary.replace(destination)
    LOGGER.info("Wrote %s rows to %s", len(output), destination)


def update_history(current_dataframe: pd.DataFrame) -> pd.DataFrame:
    if HISTORY_FILE.exists():
        try:
            history = pd.read_csv(HISTORY_FILE, sep=";", encoding="utf-8-sig")
        except Exception as exc:
            raise RuntimeError(f"Existing history file cannot be read: {exc}") from exc
        combined_history = pd.concat([history, current_dataframe], ignore_index=True)
    else:
        combined_history = current_dataframe.copy()

    # One snapshot per RecordId per day, while preserving changes across days.
    required_history_keys = ["RecordId", "SnapshotDate"]
    if all(column in combined_history.columns for column in required_history_keys):
        combined_history = combined_history.drop_duplicates(
            subset=required_history_keys, keep="last"
        )

    return combined_history


def update_statistics_history(statistics_dataframe: pd.DataFrame) -> pd.DataFrame:
    if STATISTICS_HISTORY_FILE.exists():
        try:
            history = pd.read_csv(
                STATISTICS_HISTORY_FILE, sep=";", encoding="utf-8-sig"
            )
            return pd.concat([history, statistics_dataframe], ignore_index=True)
        except Exception as exc:
            add_warning(
                "STATISTICS_HISTORY_RESET",
                f"Statistics history could not be read and will restart: {exc}",
            )
    return statistics_dataframe.copy()


def log_summary(statistics: dict[str, Any]) -> None:
    LOGGER.info("=" * 72)
    LOGGER.info("PIPELINE QUALITY SUMMARY")
    LOGGER.info("M365 accepted             : %s", statistics["M365AcceptedRecords"])
    LOGGER.info("Azure accepted            : %s", statistics["AzureAcceptedRecords"])
    LOGGER.info("Accepted total            : %s", statistics["AcceptedRecords"])
    LOGGER.info("Rejected total            : %s", statistics["RejectedRecords"])
    LOGGER.info("Rejection rate            : %.2f%%", statistics["RejectionRate"] * 100)
    LOGGER.info("Missing releasedate       : %s", statistics["MissingReleaseDateCount"])
    LOGGER.info(
        "Missing releasedate rate  : %.2f%%",
        statistics["MissingReleaseDateRate"] * 100,
    )
    LOGGER.info("Missing title             : %s", statistics["MissingTitleCount"])
    LOGGER.info("Missing URL               : %s", statistics["MissingUrlCount"])
    LOGGER.info("Warnings                  : %s", len(PIPELINE_WARNINGS))
    LOGGER.info("=" * 72)


# -----------------------------------------------------------------------------
# MAIN
# -----------------------------------------------------------------------------


def main() -> None:
    LOGGER.info("Release Communications transformation started")
    previous_statistics = read_previous_statistics()

    m365_payload = get_json(M365_URL, "M365")
    azure_payload = get_json(AZURE_URL, "AZURE")

    m365_records, m365_rejected, m365_raw_count = process_feed(
        "M365", m365_payload
    )
    azure_records, azure_rejected, azure_raw_count = process_feed(
        "AZURE", azure_payload
    )

    # Endpoint health checks happen before combining or writing any Power BI file.
    if not m365_records:
        raise RuntimeError("M365 endpoint returned no valid records.")
    if not azure_records:
        raise RuntimeError("Azure endpoint returned no valid records.")

    accepted = m365_records + azure_records
    rejected = m365_rejected + azure_rejected
    combined_dataframe = pd.DataFrame(accepted)

    statistics = run_quality_checks(
        combined_dataframe=combined_dataframe,
        accepted=accepted,
        rejected=rejected,
        m365_records=m365_records,
        azure_records=azure_records,
        previous_statistics=previous_statistics,
    )
    statistics["M365RawRecords"] = m365_raw_count
    statistics["AzureRawRecords"] = azure_raw_count
    statistics["WarningCount"] = len(PIPELINE_WARNINGS)

    # No publication occurs before all hard quality gates have succeeded.
    combined_dataframe = combined_dataframe.sort_values(
        by=["Source", "PublishedDate", "ReleaseId"],
        ascending=[True, False, True],
        na_position="last",
    ).reset_index(drop=True)

    rejected_dataframe = pd.DataFrame(rejected)
    warnings_dataframe = pd.DataFrame(
        PIPELINE_WARNINGS,
        columns=["WarningAtUtc", "WarningCode", "WarningMessage"],
    )
    statistics_dataframe = pd.DataFrame([statistics])
    history_dataframe = update_history(combined_dataframe)
    statistics_history_dataframe = update_statistics_history(statistics_dataframe)

    write_csv_atomic(combined_dataframe, NORMALIZED_FILE, OUTPUT_COLUMNS)
    write_csv_atomic(history_dataframe, HISTORY_FILE)
    write_csv_atomic(rejected_dataframe, REJECTED_FILE)
    write_csv_atomic(warnings_dataframe, WARNINGS_FILE)
    write_csv_atomic(statistics_dataframe, STATISTICS_FILE)
    write_csv_atomic(statistics_history_dataframe, STATISTICS_HISTORY_FILE)

    log_summary(statistics)
    LOGGER.info("Release Communications transformation completed successfully")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        LOGGER.exception("Pipeline failed: %s", exc)
        raise
