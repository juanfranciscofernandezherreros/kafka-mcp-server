"""Focused integration test for kafka_list_topics over real MCP HTTP."""
import argparse
import asyncio
import json
import re
import time
import uuid

from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

URL = "http://127.0.0.1:8888/mcp"
ROW = re.compile(r"• ([A-Za-z0-9._-]+) \(partitions: (\d+), replication: (\d+)\)")


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def parse_topics(text):
    if text == "No topics found in the Kafka cluster.":
        return {}
    lines = text.splitlines()
    require(bool(lines) and lines[0] == "Topics in Kafka cluster:",
            f"Unexpected listing or Kafka error: {text}")
    topics = {}
    for line in lines[1:]:
        match = ROW.fullmatch(line)
        require(match is not None, f"Malformed topic entry: {line}")
        name, partitions, replication = match.groups()
        require(name not in topics, f"Duplicate topic: {name}")
        require(int(partitions) > 0 and int(replication) > 0,
                f"Invalid metadata for {name}: {line}")
        topics[name] = (int(partitions), int(replication))
    require(bool(topics), "Unexpected empty list without empty-list message")
    require(list(topics) == sorted(topics), "Topics are not sorted by name")
    return topics


async def run(read_only):
    async with streamablehttp_client(URL) as (read, write, _):
        async with ClientSession(read, write) as session:
            await session.initialize()
            tools = (await session.list_tools()).tools
            names = {tool.name for tool in tools}
            required = {"kafka_list_topics"}
            if not read_only:
                required.update({"kafka_create_topic", "kafka_delete_topic"})
            require(required <= names, f"Missing MCP tools: {required - names}")
            print("[OK] MCP connection and tool discovery")

            async def call(name, arguments):
                result = await session.call_tool(name, arguments)
                require(not result.isError, f"{name}: {result}")
                require(bool(result.content) and result.content[0].type == "text",
                        f"{name}: missing text response")
                return result.content[0].text

            async def listing():
                return parse_topics(await call("kafka_list_topics", {}))

            async def until(predicate, description):
                deadline = time.monotonic() + 30
                while True:
                    observed = await listing()
                    if predicate(observed):
                        return observed
                    if time.monotonic() >= deadline:
                        raise RuntimeError(f"Timed out: {description}; observed={observed}")
                    await asyncio.sleep(1)

            baseline = await listing()
            print(f"[OK] Initial listing: {len(baseline)} topic(s)")
            for name, (partitions, replication) in baseline.items():
                print(f"  {name}: partitions={partitions}, replication={replication}")

            if read_only:
                print("PASS: kafka_list_topics (read-only)")
                return

            prefix = "mcp-list-test-" + uuid.uuid4().hex[:12]
            expected = {prefix + "-a": (1, 1), prefix + "-b": (3, 1)}
            require(not (expected.keys() & baseline.keys()), "Test name collision")
            created = []
            try:
                for name, (partitions, replication) in expected.items():
                    result = json.loads(await call("kafka_create_topic", {
                        "name": name, "partitions": partitions,
                        "replication_factor": replication,
                    }))
                    require(result.get("status") == "success", f"Create failed: {result}")
                    created.append(name)
                    print(f"[OK] Create requested: {name}")

                observed = await until(
                    lambda topics: all(topics.get(n) == m for n, m in expected.items()),
                    "both test topics with correct partition and replication counts",
                )
                require(baseline.keys() <= observed.keys(),
                        "A pre-existing topic disappeared; check concurrent changes")
                print("[OK] Both test topics listed with correct metadata")
                for name in expected:
                    print(f"  {name}: partitions={observed[name][0]}, replication={observed[name][1]}")
                print("[OK] Pre-existing topics still listed")
            finally:
                errors = []
                for name in created:
                    try:
                        result = json.loads(await call("kafka_delete_topic", {"name": name}))
                        require(result.get("status") == "success", f"Delete failed: {result}")
                    except Exception as exc:
                        errors.append(f"{name}: {exc}")
                if created:
                    try:
                        await until(lambda topics: not (set(created) & topics.keys()),
                                    "test topics removed")
                        print("[OK] Test topics removed")
                    except Exception as exc:
                        errors.append(str(exc))
                if errors:
                    raise RuntimeError("Cleanup failed: " + "; ".join(errors))

            print("PASS: kafka_list_topics (create, list, metadata, cleanup)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--read-only", action="store_true",
                        help="Only list topics; do not create or delete anything")
    args = parser.parse_args()
    asyncio.run(run(args.read_only))
