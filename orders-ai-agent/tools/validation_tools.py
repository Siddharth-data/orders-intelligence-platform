from tools.source_tools import get_expected_order_ids
from tools.bigquery_tools import get_actual_order_ids


def check_data_completeness(processing_date: str):
    """Check completed and shipped order completeness for a date."""

    result = {
        "processing_date": processing_date,
        "status": "COMPLETE"
    }

    for date_type in ["completed_date", "shipped_date"]:

        expected = get_expected_order_ids(
            processing_date,
            date_type
        )

        actual = get_actual_order_ids(
            processing_date,
            date_type
        )

        missing = expected - actual
        unexpected = actual - expected
        matched = expected & actual

        completeness = (
            round(len(matched) / len(expected) * 100, 2)
            if expected else None
        )

        result[date_type] = {
            "expected_count": len(expected),
            "actual_count": len(actual),
            "matched_count": len(matched),
            "missing_count": len(missing),
            "unexpected_count": len(unexpected),
            "missing_order_ids": sorted(missing)[:20],
            "unexpected_order_ids": sorted(unexpected)[:20],
            "completeness_percentage": completeness
        }

        if missing or unexpected:
            result["status"] = "INCOMPLETE"

    if (
        result["status"] == "COMPLETE"
        and result["completed_date"]["expected_count"] == 0
        and result["shipped_date"]["expected_count"] == 0
    ):
        result["status"] = "NO_SOURCE_DATA"

    return result