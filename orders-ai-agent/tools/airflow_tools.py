import requests
from datetime import datetime, timezone
from uuid import uuid4
from urllib.parse import quote

from config import (
    AIRFLOW_BASE_URL,
    AIRFLOW_USERNAME,
    AIRFLOW_PASSWORD,
    AIRFLOW_DAG_ID
)


def get_airflow_token():

    response = requests.post(
        f"{AIRFLOW_BASE_URL}/auth/token",
        json={
            "username": AIRFLOW_USERNAME,
            "password": AIRFLOW_PASSWORD
        },
        timeout=30
    )

    response.raise_for_status()

    return response.json()["access_token"]


def get_headers():

    token = get_airflow_token()

    return {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }


def get_pipeline_details():

    response = requests.get(
        f"{AIRFLOW_BASE_URL}/api/v2/dags/{AIRFLOW_DAG_ID}",
        headers=get_headers(),
        timeout=30
    )

    response.raise_for_status()

    return response.json()

def trigger_pipeline():
    """Trigger the CDC data pipeline in Airflow."""

    run_id = f"agent__{uuid4().hex}"

    response = requests.post(
        f"{AIRFLOW_BASE_URL}/api/v2/dags/{AIRFLOW_DAG_ID}/dagRuns",
        headers=get_headers(),
        json={
            "dag_run_id": run_id,
            "logical_date": datetime.now(timezone.utc).isoformat(),
            "conf": {}
        },
        timeout=30
    )

    response.raise_for_status()

    result = response.json()

    return {
        "dag_id": AIRFLOW_DAG_ID,
        "run_id": result["dag_run_id"],
        "status": result["state"]
    }

def get_pipeline_status(run_id: str):
    """Retrieve the execution status of a specific CDC pipeline run."""

    encoded_run_id = quote(run_id, safe="")

    response = requests.get(
        f"{AIRFLOW_BASE_URL}/api/v2/dags/"
        f"{AIRFLOW_DAG_ID}/dagRuns/{encoded_run_id}",
        headers=get_headers(),
        timeout=30
    )

    response.raise_for_status()

    result = response.json()

    return {
        "run_id": result["dag_run_id"],
        "status": result["state"],
        "start_date": result.get("start_date"),
        "end_date": result.get("end_date")
    }

def get_failed_tasks(run_id: str):
    """Identify failed tasks in a specific CDC pipeline run."""

    encoded_run_id = quote(run_id, safe="")

    response = requests.get(
        f"{AIRFLOW_BASE_URL}/api/v2/dags/"
        f"{AIRFLOW_DAG_ID}/dagRuns/{encoded_run_id}/taskInstances",
        headers=get_headers(),
        timeout=30
    )

    response.raise_for_status()

    tasks = response.json()["task_instances"]

    failed_tasks = [
        {
            "task_id": task["task_id"],
            "state": task["state"],
            "try_number": task.get("try_number")
        }
        for task in tasks
        if task["state"] in ["failed", "upstream_failed"]
    ]

    return {
        "run_id": run_id,
        "failed_task_count": len(failed_tasks),
        "failed_tasks": failed_tasks
    }