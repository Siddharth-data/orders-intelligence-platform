import requests
from datetime import date
from config import SOURCE_API_BASE_URL


def get_expected_order_ids(
    processing_date: str,
    date_type: str
):
    date.fromisoformat(processing_date)

    if date_type not in ["completed_date", "shipped_date"]:
        raise ValueError("Invalid date type")

    response = requests.get(
        f"{SOURCE_API_BASE_URL}/orders",
        params={date_type: processing_date},
        timeout=30
    )

    response.raise_for_status()

    records = response.json()

    return {record["order_id"] for record in records}