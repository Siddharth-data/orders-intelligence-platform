from agent import agent
from langchain_core.messages import HumanMessage

result = agent.invoke(
    {
        "messages": [
            HumanMessage(
                content=(
                     "Check the pipeline status for run ID "
        "agent__d125db51528947f6a1294dd6ad844963"
                )
            )
        ]
    },
    config={"recursion_limit": 10}
)

for message in result["messages"]:

    print("\nMessage type:", message.type)

    if getattr(message, "tool_calls", None):
        print("Tool calls:", message.tool_calls)

    print("Content:", message.content)