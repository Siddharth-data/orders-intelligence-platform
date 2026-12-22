"""Run the project graph with synthetic inputs and no cloud access."""
import os
import sys

os.environ.update(OLLAMA_MODEL="qwen3:1.7b", OLLAMA_BASE_URL="http://127.0.0.1:11434")
import agent
from tools import validation_tools as validation


def status(run_id):
    if run_id not in ("demo-01", "demo-02"):
        return {"error": "Choose demo-01 or demo-02"}
    return {"run_id": run_id, "state": "failed" if run_id == "demo-01" else "success"}


def failures(run_id):
    result = status(run_id)
    if "state" in result:
        result["failed_tasks"] = ["load_orders"] if run_id == "demo-01" else []
    return result


def records(day, field, warehouse=False):
    if day != "2026-05-01":
        return set()
    if field == "shipped_date":
        return {101, 102}
    return {101, 102, 104} if warehouse else {101, 102, 103}


# Only replace external reads. Keep the real validation and graph execution.
agent.llm_with_tools = agent.llm.model_copy(update={"reasoning": False, "num_predict": 300}).bind_tools(agent.tools)
agent.get_pipeline_status = status
agent.get_failed_tasks = failures
validation.get_expected_order_ids = records
validation.get_actual_order_ids = lambda day, field: records(day, field, True)


def ask(question):
    result = agent.agent.invoke(
        {"messages": [("user", question + " /no_think")]},
        config={"recursion_limit": 9},
    )
    for message in result["messages"]:
        if message.type == "tool":
            print(message.name, message.content)
    print(result["messages"][-1].content)


if __name__ == "__main__":
    ask(" ".join(sys.argv[1:]) or "Which tasks failed in run demo-01?")
