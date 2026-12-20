from datetime import date
from google.cloud import bigquery

from config import (
    GCP_PROJECT_ID,
    BIGQUERY_DATASET,
    BIGQUERY_TABLE
)


def get_actual_order_ids(
    processing_date: str,
    date_type: str
):
    processing_day = date.fromisoformat(processing_date)

    date_columns = {
        "completed_date": "completed_at",
        "shipped_date": "shipped_at"
    }

    if date_type not in date_columns:
        raise ValueError("Invalid date type")

    column = date_columns[date_type]

    client = bigquery.Client(
        project=GCP_PROJECT_ID,
        location="US"
    )

    query = f"""
        SELECT DISTINCT order_id
        FROM `{GCP_PROJECT_ID}.{BIGQUERY_DATASET}.{BIGQUERY_TABLE}`
        WHERE DATE({column}) = @processing_date
    """

    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "processing_date",
                "DATE",
                processing_day
            )
        ],
        maximum_bytes_billed=100 * 1024 * 1024
    )

    rows = client.query(
        query,
        job_config=job_config
    ).result()

    return {row.order_id for row in rows}