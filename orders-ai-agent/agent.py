from langchain_core.tools import tool
from langchain_ollama import ChatOllama

from langgraph.graph import StateGraph, MessagesState, START
from langgraph.prebuilt import ToolNode, tools_condition

from config import OLLAMA_MODEL, OLLAMA_BASE_URL

from tools.airflow_tools import (
    get_pipeline_status,
    get_failed_tasks
)

from tools.validation_tools import (
    check_data_completeness
)


@tool
def pipeline_status(run_id: str) -> dict:
    """Get the execution status of a CDC pipeline run using its run ID."""
    return get_pipeline_status(run_id)


@tool
def failed_tasks(run_id: str) -> dict:
    """Identify failed tasks in a CDC pipeline run using its run ID."""
    return get_failed_tasks(run_id)


@tool
def data_completeness(processing_date: str) -> dict:
    """Check completed and shipped order completeness for a date in YYYY-MM-DD format."""
    return check_data_completeness(processing_date)


tools = [
    pipeline_status,
    failed_tasks,
    data_completeness
]

llm = ChatOllama(
    model=OLLAMA_MODEL,
    base_url=OLLAMA_BASE_URL,
    temperature=0,
    num_ctx=4096
)

llm_with_tools = llm.bind_tools(tools)

from langchain_core.messages import SystemMessage


SYSTEM_PROMPT = """
You are a data engineering operations assistant.

You monitor an orders CDC pipeline using Airflow
and BigQuery.

Rules:
- Use tools to retrieve actual pipeline information.
- Never invent record counts or pipeline statuses.
- Dates must use YYYY-MM-DD format.
- Ask for clarification if a required input is missing.
- Report missing and unexpected records separately.
- Do not claim that recovery has happened.
- If a tool fails, report the error.
- Keep your answers concise.
"""


def agent_node(state: MessagesState):

    messages = [
        SystemMessage(content=SYSTEM_PROMPT)
    ] + state["messages"]

    response = llm_with_tools.invoke(messages)

    return {"messages": [response]}

workflow = StateGraph(MessagesState)

workflow.add_node("agent", agent_node)

workflow.add_node(
    "tools",
    ToolNode(tools)
)

workflow.add_edge(START, "agent")

workflow.add_conditional_edges(
    "agent",
    tools_condition
)

workflow.add_edge("tools", "agent")

agent = workflow.compile()