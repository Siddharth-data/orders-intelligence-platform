import os
import json
import requests
import pendulum

from datetime import timedelta

from airflow.sdk import dag, task, get_current_context, BaseHook
from airflow.timetables.trigger import CronPartitionTimetable
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from google.cloud import bigquery
import hashlib


@dag(
    dag_id="orders_pipeline",
    schedule=CronPartitionTimetable(
        "0 18 * * *",
        timezone="UTC",
        run_offset=-1
    ),
    start_date=pendulum.datetime(
        2026, 9, 1, 18, 0, tz="UTC"
    ),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=2)
    },
    tags=["orders", "gcs", "data-engineering"]
)
def orders_pipeline():

    @task
    def get_processing_date():

        context = get_current_context()
        dag_run = context["dag_run"]

        manual_date = (dag_run.conf or {}).get("processing_date")

        if manual_date:
            processing_date = pendulum.parse(
                manual_date, strict=True
            ).date()

        elif dag_run.partition_date is not None:
            processing_date = dag_run.partition_date.date()

        else:
            raise ValueError("Processing date is missing")

        print(f"Processing date: {processing_date}")

        return str(processing_date)


    @task
    def extract_and_upload(processing_date, date_type):

        api_base_url = os.environ["ORDERS_API_BASE_URL"]
        bucket_name = os.environ["GCS_BUCKET"]

        response = requests.get(
            f"{api_base_url}/orders",
            params={date_type: processing_date},
            timeout=60
        )

        response.raise_for_status()

        orders = response.json()

        if not isinstance(orders, list):
            raise ValueError("Expected a list of orders")

        object_name = (
            f"orders/{date_type}={processing_date}/orders.json"
        )

        hook = GCSHook(
            gcp_conn_id="google_cloud_default"
        )

        hook.upload(
            bucket_name=bucket_name,
            object_name=object_name,
            data=json.dumps(orders, indent=2),
            mime_type="application/json"
        )

        print(f"Records extracted: {len(orders)}")
        print(f"Uploaded: gs://{bucket_name}/{object_name}")

        return {
            "bucket_name": bucket_name,
            "object_name": object_name,
            "record_count": len(orders),
            "processing_date": processing_date,
            "date_type": date_type
        }


    @task
    def validate_ingestion(completed, shipped):

        hook = GCSHook(
            gcp_conn_id="google_cloud_default"
        )

        for dataset in [completed, shipped]:

            downloaded_data = hook.download(
                bucket_name=dataset["bucket_name"],
                object_name=dataset["object_name"]
            )

            records = json.loads(downloaded_data)

            if not isinstance(records, list):
                raise ValueError("Invalid JSON structure")

            if len(records) != dataset["record_count"]:
                raise ValueError("Record count mismatch")

            print(
                f"{dataset['date_type']}: "
                f"{len(records)} records validated"
            )

        print("Ingestion validation successful!")


    processing_date = get_processing_date()

    completed = extract_and_upload.override(
        task_id="extract_completed_orders"
    )(
        processing_date,
        "completed_date"
    )

    shipped = extract_and_upload.override(
        task_id="extract_shipped_orders"
    )(
        processing_date,
        "shipped_date"
    )

    validate_ingestion(completed, shipped)
    @task
    def transfer_to_databricks(completed, shipped):

        conn = BaseHook.get_connection("databricks_default")

        host = conn.host.rstrip("/")

        if not host.startswith("https://"):
            host = f"https://{host}"

        headers = {
            "Authorization": f"Bearer {conn.password}"
        }

        volume_path = "/Volumes/workspace/bronze/raw_orders"

        gcs_hook = GCSHook(
            gcp_conn_id="google_cloud_default"
        )

        transferred_files = []

        for dataset in [completed, shipped]:

            bucket_name = dataset["bucket_name"]
            object_name = dataset["object_name"]

            # Download raw JSON from GCS

            data = gcs_hook.download(
                bucket_name=bucket_name,
                object_name=object_name
            )

            # Calculate checksum

            checksum = hashlib.sha256(data).hexdigest()

            # Create destination directories

            directories = object_name.split("/")[:-1]

            current_path = volume_path

            for directory in directories:

                current_path = f"{current_path}/{directory}"

                response = requests.put(
                    f"{host}/api/2.0/fs/directories{current_path}",
                    headers=headers,
                    timeout=60
                )

                response.raise_for_status()

            # Upload file to Databricks

            destination = f"{volume_path}/{object_name}"

            response = requests.put(
                f"{host}/api/2.0/fs/files{destination}",
                headers={
                    **headers,
                    "Content-Type": "application/octet-stream"
                },
                params={"overwrite": "true"},
                data=data,
                timeout=60
            )

            response.raise_for_status()

            print(f"Transferred: {destination}")

            transferred_files.append({
                "destination": destination,
                "record_count": dataset["record_count"],
                "processing_date": dataset["processing_date"],
                "date_type": dataset["date_type"],
                "checksum": checksum
            })

        return transferred_files
    @task
    def validate_databricks_transfer(transferred_files):

        conn = BaseHook.get_connection("databricks_default")

        host = conn.host.rstrip("/")

        if not host.startswith("https://"):
            host = f"https://{host}"

        headers = {
            "Authorization": f"Bearer {conn.password}"
        }

        for dataset in transferred_files:

            destination = dataset["destination"]

            response = requests.get(
                f"{host}/api/2.0/fs/files{destination}",
                headers=headers,
                timeout=60
            )

            response.raise_for_status()

            data = response.content

            # Validate file integrity

            actual_checksum = hashlib.sha256(data).hexdigest()

            if actual_checksum != dataset["checksum"]:
                raise ValueError(
                    f"Checksum mismatch: {destination}"
                )

            # Validate JSON structure

            records = json.loads(data)

            if not isinstance(records, list):
                raise ValueError("Invalid JSON structure")

            # Validate record count

            if len(records) != dataset["record_count"]:
                raise ValueError(
                    f"Record count mismatch: {destination}"
                )

            print(
                f"Validated {dataset['date_type']}: "
                f"{len(records)} records"
            )

        print("Databricks transfer validation successful!")
        processing_date = get_processing_date()

    completed = extract_and_upload.override(
        task_id="extract_completed_orders"
    )(processing_date, "completed_date")

    shipped = extract_and_upload.override(
        task_id="extract_shipped_orders"
    )(processing_date, "shipped_date")

    validated = validate_ingestion(completed, shipped)

    transferred = transfer_to_databricks(completed, shipped)

    validated >> transferred

    validate_databricks_transfer(transferred)

    @task
    def export_silver_to_gcs():

        conn = BaseHook.get_connection("databricks_default")

        host = conn.host.rstrip("/")

        if not host.startswith("https://"):
            host = f"https://{host}"

        headers = {
            "Authorization": f"Bearer {conn.password}"
        }

        export_path = "/Volumes/workspace/silver/exports/orders"

        # List exported files
        response = requests.get(
            f"{host}/api/2.0/fs/directories{export_path}",
            headers=headers,
            timeout=60
        )

        response.raise_for_status()

        files = response.json()["contents"]

        parquet_files = [
            file["path"]
            for file in files
            if file["path"].endswith(".parquet")
        ]

        if len(parquet_files) != 1:
            raise ValueError("Expected exactly one Parquet file")

        # Download Parquet file
        response = requests.get(
            f"{host}/api/2.0/fs/files{parquet_files[0]}",
            headers=headers,
            timeout=120
        )

        response.raise_for_status()

        parquet_data = response.content

        # Upload to GCS
        bucket_name = os.environ["GCS_BUCKET"]

        object_name = "silver/orders/orders.parquet"

        hook = GCSHook(
            gcp_conn_id="google_cloud_default"
        )

        hook.upload(
            bucket_name=bucket_name,
            object_name=object_name,
            data=parquet_data,
            mime_type="application/octet-stream"
        )

        gcs_uri = f"gs://{bucket_name}/{object_name}"

        print(f"Silver export uploaded: {gcs_uri}")

        return gcs_uri
    @task
    def load_to_bigquery(gcs_uri):

        client = bigquery.Client(
           project="ga-4-airflow",
           location="US"
        )

        table_id = "ga-4-airflow.orders_analytics.orders"

        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            create_disposition=bigquery.CreateDisposition.CREATE_IF_NEEDED
        )

        load_job = client.load_table_from_uri(
            gcs_uri,
            table_id,
            job_config=job_config
        )

        load_job.result()

        table = client.get_table(table_id)

        print(f"BigQuery table: {table_id}")
        print(f"Rows loaded: {table.num_rows}")

        return {
            "table_id": table_id,
            "record_count": table.num_rows,
            "loaded_rows": load_job.output_rows,
            "job_id": load_job.job_id
        }
    @task
    def validate_bigquery(load_result):

        client = bigquery.Client(
            project="ga-4-airflow",
            location="US"
        )

        table_id = load_result["table_id"]

        query = f"""
            SELECT
                COUNT(*) AS total_records,
                COUNT(DISTINCT order_id) AS unique_orders,
                COUNTIF(order_id IS NULL) AS null_orders
            FROM `{table_id}`
        """

        result = next(iter(client.query(query).result()))

        print(f"Total records: {result.total_records}")
        print(f"Unique orders: {result.unique_orders}")
        print(f"Null orders: {result.null_orders}")

        if result.total_records != load_result["loaded_rows"]:
            raise ValueError("Record count mismatch")

        if result.total_records != result.unique_orders:
            raise ValueError("Duplicate orders detected")

        if result.null_orders > 0:
            raise ValueError("Null order IDs detected")

        print("BigQuery validation successful!")
    silver_export = export_silver_to_gcs()

    bigquery_load = load_to_bigquery(silver_export)

    validate_bigquery(bigquery_load)


orders_pipeline()