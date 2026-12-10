"""Integration smoke test against the running local MCP HTTP server."""
import asyncio
import json
import uuid

from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client


async def main():
    topic = "mcp-smoke-" + uuid.uuid4().hex[:12]
    async with streamablehttp_client("http://127.0.0.1:8000/mcp") as (read, write, _):
        async with ClientSession(read, write) as session:
            await session.initialize()
            tools = await session.list_tools()
            assert "kafka_search_messages" in {tool.name for tool in tools.tools}

            async def call(name, arguments):
                result = await session.call_tool(name, arguments)
                assert not result.isError, result
                return result.content[0].text

            created = json.loads(await call("kafka_create_topic", {
                "name": topic, "partitions": 1, "replication_factor": 1,
            }))
            assert created["status"] == "success", created
            try:
                for order in ("12345", "67890"):
                    sent = json.loads(await call("kafka_send_message", {
                        "topic": topic, "key": order,
                        "message": {"orderId": order, "status": "CREATED"},
                    }))
                    assert sent["status"] == "success", sent
                    if order == "12345":
                        target = sent["metadata"]
                for filters in (
                    {"key": "12345"},
                    {"field": "orderId", "value": "12345"},
                    {"text": "12345"},
                    {"partition": target["partition"], "offset": target["offset"]},
                ):
                    found = json.loads(await call("kafka_search_messages", {
                        "topic": topic, **filters,
                    }))
                    assert len(found["matches"]) == 1, found
                    assert found["matches"][0]["offset"] == target["offset"], found
                print("PASS: MCP tool discovery, Kafka produce, key/JSON/text/offset search")
            finally:
                # Delete only the randomly named topic created by this test.
                deleted = json.loads(await call("kafka_delete_topic", {"name": topic}))
                assert deleted["status"] == "success", deleted


if __name__ == "__main__":
    asyncio.run(main())
