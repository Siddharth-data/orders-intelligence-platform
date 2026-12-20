import os
import json
import hashlib
import requests
import pendulum

from datetime import timedelta
from airflow.sdk import dag, task, BaseHook
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from google.cloud import bigquery
import time

from airflow.sdk import Variable, get_current_context


@dag(
    dag_id="orders_cdc_pipeline",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=2)
    },
    tags=["orders", "cdc"]
)
def orders_cdc_pipeline():

    @task
    def extract_cdc_events():

        api_url = os.environ["ORDERS_API_BASE_URL"]

        response = requests.get(
            f"{api_url}/orders/changes",
            params={"limit": 1000},
            timeout=60
        )

        response.raise_for_status()

        events = response.json()

        if not isinstance(events, list):
            raise ValueError("Invalid CDC response")

        print(f"CDC events extracted: {len(events)}")

        if not events:
            return {"record_count": 0}

        event_ids = sorted(
            event["event_id"] for event in events
        )

        batch_id = hashlib.sha256(
            json.dumps(event_ids).encode()
        ).hexdigest()

        object_name = (
            f"cdc/orders/batch_id={batch_id}/events.json"
        )

        bucket_name = os.environ["GCS_BUCKET"]

        hook = GCSHook(
            gcp_conn_id="google_cloud_default"
        )

        data = json.dumps(events).encode()

        hook.upload(
            bucket_name=bucket_name,
            object_name=object_name,
            data=data,
            mime_type="application/json"
        )

        return {
            "batch_id": batch_id,
            "bucket_name": bucket_name,
            "object_name": object_name,
            "event_ids": event_ids,
            "record_count": len(events),
            "checksum": hashlib.sha256(data).hexdigest()
        }


    @task
    def transfer_cdc_to_databricks(batch):

        if batch["record_count"] == 0:
            print("No new CDC events")
            return batch

        conn = BaseHook.get_connection(
            "databricks_default"
        )

        host = conn.host.rstrip("/")

        if not host.startswith("https://"):
            host = f"https://{host}"

        headers = {
            "Authorization": f"Bearer {conn.password}"
        }

        hook = GCSHook(
            gcp_conn_id="google_cloud_default"
        )

        data = hook.download(
            bucket_name=batch["bucket_name"],
            object_name=batch["object_name"]
        )

        if hashlib.sha256(data).hexdigest() != batch["checksum"]:
            raise ValueError("GCS checksum mismatch")

        volume_path = (
            "/Volumes/workspace/bronze/raw_orders"
        )

        current_path = volume_path

        for directory in batch["object_name"].split("/")[:-1]:

            current_path = f"{current_path}/{directory}"

            response = requests.put(
                f"{host}/api/2.0/fs/directories{current_path}",
                headers=headers,
                timeout=60
            )

            response.raise_for_status()

        destination = (
            f"{volume_path}/{batch['object_name']}"
        )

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

        # Validate the uploaded file

        response = requests.get(
            f"{host}/api/2.0/fs/files{destination}",
            headers=headers,
            timeout=60
        )

        response.raise_for_status()

        if hashlib.sha256(response.content).hexdigest() != batch["checksum"]:
            raise ValueError("Databricks checksum mismatch")

        print(f"CDC batch transferred: {destination}")

        return {
            **batch,
            "destination": destination
        }

    @task
    def export_cdc_to_gcs(batch):

        if batch["record_count"] == 0:
            return None

        conn = BaseHook.get_connection(
            "databricks_default"
        )

        host = conn.host.rstrip("/")

        if not host.startswith("https://"):
            host = f"https://{host}"

        headers = {
            "Authorization": f"Bearer {conn.password}"
        }

        export_path = (
              "/Volumes/workspace/silver/exports/"
              f"orders_cdc/batch_id={batch['batch_id']}"
        )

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
            raise ValueError(
                "Expected exactly one Parquet file"
            )

        response = requests.get(
            f"{host}/api/2.0/fs/files{parquet_files[0]}",
            headers=headers,
            timeout=120
        )

        response.raise_for_status()

        bucket_name = os.environ["GCS_BUCKET"]

        object_name = (
            f"silver/cdc/batch_id={batch['batch_id']}"
            "/orders.parquet"
        )

        hook = GCSHook(
            gcp_conn_id="google_cloud_default"
        )

        hook.upload(
            bucket_name=bucket_name,
            object_name=object_name,
            data=response.content,
            mime_type="application/octet-stream"
        )

        return f"gs://{bucket_name}/{object_name}"
    @task
    def load_cdc_staging(gcs_uri):

        if gcs_uri is None:
            return None

        client = bigquery.Client(
            project="ga-4-airflow",
            location="US"
        )

        table_id = (
            "ga-4-airflow.orders_analytics."
            "orders_cdc_staging"
        )

        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=(
                bigquery.WriteDisposition.WRITE_TRUNCATE
            ),
            create_disposition=(
                bigquery.CreateDisposition.CREATE_IF_NEEDED
            )
        )

        job = client.load_table_from_uri(
            gcs_uri,
            table_id,
            job_config=job_config
        )

        job.result()

        print("Staging rows loaded:", job.output_rows)

        return table_id
    @task
    def merge_bigquery_orders(staging_table):

        if staging_table is None:
            return None

        client = bigquery.Client(
            project="ga-4-airflow",
            location="US"
        )

        query = f"""
            MERGE `ga-4-airflow.orders_analytics.orders` T

            USING `{staging_table}` S

            ON T.order_id = S.order_id

            WHEN MATCHED
            AND S.last_event_id >
                COALESCE(T.last_event_id, 0)

            THEN UPDATE SET
                customer_id = S.customer_id,
                order_date = S.order_date,
                status = S.status,
                total_amount = S.total_amount,
                completed_at = S.completed_at,
                shipped_at = S.shipped_at,
                last_event_id = S.last_event_id,
                last_changed_at = S.last_changed_at,
                is_deleted = S.is_deleted,
                ingestion_timestamp = S.ingestion_timestamp

            WHEN NOT MATCHED

            THEN INSERT (
                order_id,
                customer_id,
                order_date,
                status,
                total_amount,
                completed_at,
                shipped_at,
                last_event_id,
                last_changed_at,
                is_deleted,
                ingestion_timestamp
            )

            VALUES (
                S.order_id,
                S.customer_id,
                S.order_date,
                S.status,
                S.total_amount,
                S.completed_at,
                S.shipped_at,
                S.last_event_id,
                S.last_changed_at,
                S.is_deleted,
                S.ingestion_timestamp
            )
        """

        job_config = bigquery.QueryJobConfig(
            maximum_bytes_billed=100 * 1024 * 1024
        )

        job = client.query(
            query,
            job_config=job_config
        )

        job.result()

        print(
            "Affected rows:",
            job.num_dml_affected_rows
        )

        print(
            "Bytes billed:",
            job.total_bytes_billed
        )

        return {
            "job_id": job.job_id,
            "affected_rows": job.num_dml_affected_rows
        }
    @task(execution_timeout=timedelta(minutes=25))
    def run_databricks_notebook(batch):

        if batch["record_count"] == 0:
            print("No CDC events to process")
            return batch

        conn = BaseHook.get_connection(
            "databricks_default"
        )

        host = conn.host.rstrip("/")

        if not host.startswith("https://"):
            host = f"https://{host}"

        headers = {
            "Authorization": f"Bearer {conn.password}",
            "Content-Type": "application/json"
        }

        job_id = int(
            Variable.get("databricks_cdc_job_id")
        )

        context = get_current_context()

        token_input = (
            f"{context['run_id']}:"
            f"{context['ti'].try_number}:"
            f"{batch['batch_id']}"
        )

        idempotency_token = hashlib.sha256(
            token_input.encode()
        ).hexdigest()

        payload = {
            "job_id": job_id,
            "idempotency_token": idempotency_token,
            "job_parameters": {
                "batch_id": batch["batch_id"],
                "batch_path": batch["destination"]
            }
        }

        response = requests.post(
             f"{host}/api/2.2/jobs/run-now",
             headers=headers,
             json=payload,
             timeout=60
        )

        print("Databricks Job ID:", job_id)
        print("Databricks response status:", response.status_code)

        if not response.ok:
            print("Databricks error response:", response.text)

        response.raise_for_status()

        run_id = response.json()["run_id"]

        print("Databricks run ID:", run_id)

        deadline = time.monotonic() + 1200

        while time.monotonic() < deadline:

            response = requests.get(
                f"{host}/api/2.2/jobs/runs/get",
                headers=headers,
                params={"run_id": run_id},
                timeout=60
            )

            response.raise_for_status()

            state = response.json()["state"]

            life_cycle_state = state.get(
                "life_cycle_state"
            )

            result_state = state.get(
                "result_state"
            )

            print(
                "Lifecycle:", life_cycle_state,
                "Result:", result_state
            )

            if life_cycle_state in [
                "TERMINATED",
                "SKIPPED",
                "INTERNAL_ERROR"
            ]:

                if result_state == "SUCCESS":

                    print("Databricks job completed")

                    return {
                        **batch,
                        "databricks_run_id": run_id
                    }

                raise RuntimeError(
                    f"Databricks job failed: {state}"
                )

            time.sleep(15)

        raise TimeoutError(
            f"Databricks run {run_id} timed out"
        )

    batch = extract_cdc_events()

    transferred = transfer_cdc_to_databricks(batch)

    processed = run_databricks_notebook(transferred)

    gcs_uri = export_cdc_to_gcs(processed)

    staging_table = load_cdc_staging(gcs_uri)

    merge_result = merge_bigquery_orders(staging_table)
    
orders_cdc_pipeline()