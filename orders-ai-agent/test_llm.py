from langchain_ollama import ChatOllama

llm = ChatOllama(
    model="qwen3:1.7b",
    temperature=0,
    num_ctx=4096
)

response = llm.invoke(
    "Explain CDC in data engineering in two sentences."
)

print(response.content)