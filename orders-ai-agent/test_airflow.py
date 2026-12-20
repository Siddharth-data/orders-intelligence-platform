from tools.airflow_tools import (
    trigger_pipeline,
    get_pipeline_status,
    get_failed_tasks
)

result = trigger_pipeline()

print("Trigger result:")
print(result)

run_id = result["run_id"]

print("\nPipeline status:")
print(get_pipeline_status(run_id))

print("\nFailed tasks:")
print(get_failed_tasks(run_id))