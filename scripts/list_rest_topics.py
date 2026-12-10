"""List every topic through the actual read-only MCP HTTP endpoint."""
import asyncio
import json

from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client


async def main():
    async with streamablehttp_client("http://127.0.0.1:8888/mcp") as (read, write, _):
        async with ClientSession(read, write) as session:
            await session.initialize()
            tools = (await session.list_tools()).tools
            if {tool.name for tool in tools} != {"kafka_list_topics"}:
                raise RuntimeError("Not the read-only REST MCP. Check Compose mode.")
            result = await session.call_tool("kafka_list_topics", {})
            if result.isError or not result.content or result.content[0].type != "text":
                raise RuntimeError(str(result))
            data = json.loads(result.content[0].text)
            if data.get("status") != "success":
                raise RuntimeError(data.get("message", str(data)))
            topics = data["topics"]
            if not isinstance(topics, list) or not all(isinstance(t, str) for t in topics):
                raise RuntimeError("Invalid topics response")
            if data["count"] != len(topics) or topics != sorted(set(topics)):
                raise RuntimeError("Invalid count, order or duplicate topics")
            print(f"Total topics: {len(topics)}")
            for name in topics:
                print(name)
            print("PASS: kafka_list_topics via REST Proxy")


if __name__ == "__main__":
    asyncio.run(main())
