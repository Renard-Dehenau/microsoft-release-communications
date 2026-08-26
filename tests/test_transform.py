import sys

from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))


from export_release_communications import (
    calculate_days,
    clean_text,
    derive_lifecycle_stage,
    derive_update_type,
    extract_records,
    first_value,
    normalize_date,
    sha256_value,
    valid_https_url,
)


def test_clean_text_removes_html():
    value = "<p>Azure&nbsp;update</p>"

    assert clean_text(value) == "Azure update"


def test_extract_root_list():
    payload = [
        {
            "id": "1",
            "title": "Example",
        }
    ]

    path, records = extract_records(payload)

    assert path == "$"
    assert len(records) == 1


def test_extract_value_wrapper():
    payload = {
        "value": [
            {
                "id": "1",
                "title": "Example",
            }
        ]
    }

    path, records = extract_records(payload)

    assert path == "value"
    assert len(records) == 1


def test_extract_nested_data_wrapper():
    payload = {
        "data": {
            "items": [
                {
                    "id": "1",
                    "title": "Example",
                }
            ]
        }
    }

    path, records = extract_records(payload)

    assert path == "data.items"
    assert len(records) == 1


def test_first_value_uses_alias_order():
    record = {
        "Name": "Example title",
        "Title": "Alternative title",
    }

    value = first_value(
        record,
        ["Title", "Name"],
    )

    assert value == "Alternative title"


def test_date_is_converted_to_utc():
    result = normalize_date(
        "2026-08-25T10:00:00+02:00"
    )

    assert result == "2026-08-25T08:00:00Z"


def test_public_preview():
    result = derive_lifecycle_stage(
        status="Public preview",
        title=None,
        summary=None,
    )

    assert result == "PUBLIC_PREVIEW"


def test_general_availability():
    result = derive_lifecycle_stage(
        status=None,
        title=(
            "Generally available: "
            "Example feature"
        ),
        summary=None,
    )

    assert result == "GENERAL_AVAILABILITY"


def test_retirement_type():
    result = derive_update_type(
        title="Retirement announcement",
        summary=None,
        category=None,
    )

    assert result == "RETIREMENT"


def test_security_type():
    result = derive_update_type(
        title="Security update",
        summary="Resolves a vulnerability",
        category=None,
    )

    assert result == "SECURITY"


def test_https_is_valid():
    assert valid_https_url(
        "https://microsoft.com/example"
    )


def test_http_is_invalid():
    assert not valid_https_url(
        "http://microsoft.com/example"
    )


def test_hash_is_stable():
    result_1 = sha256_value(
        "MICROSOFT_AZURE",
        "123",
    )

    result_2 = sha256_value(
        "microsoft_azure",
        "123",
    )

    assert result_1 == result_2