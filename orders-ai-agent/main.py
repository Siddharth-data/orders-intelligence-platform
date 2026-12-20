from agent import agent
from langchain_core.messages import HumanMessage

messages = []

print("Orders Data Engineering Agent")
print("Type 'exit' to quit.\n")

while True:

    user_input = input("You: ").strip()

    if user_input.lower() == "exit":
        break

    if not user_input:
        continue

    try:
        result = agent.invoke(
            {
                "messages": messages + [
                    HumanMessage(content=user_input)
                ]
            },
            config={"recursion_limit": 10}
        )

        messages = result["messages"]

        print("\nAgent:", messages[-1].content)
        print()

    except Exception as e:
        print(f"\nError: {e}\n")