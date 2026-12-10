"""Interactive manual MCP client, using the existing container dependencies."""
import asyncio
import json

from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client


async def main():
    async with streamablehttp_client("http://127.0.0.1:8888/mcp") as (read, write, _):
        async with ClientSession(read, write) as session:
            await session.initialize()
            print("Connected to MCP on port 8888.")
            tools = (await session.list_tools()).tools
            names = {tool.name for tool in tools}
            for tool in tools:
                print("-", tool.name)
            print("Enter a tool name, 'list', 'schema <tool>', or 'exit'.")
            while True:
                try:
                    name = (await asyncio.to_thread(input, "MCP> ")).strip()
                    if name in ("exit", "quit"):
                        return
                    if name == "list":
                        for tool in (await session.list_tools()).tools:
                            print("-", tool.name)
                        continue
                    if name.startswith("schema "):
                        requested = name.split(maxsplit=1)[1]
                        for tool in tools:
                            if tool.name == requested:
                                print(json.dumps(tool.inputSchema, indent=2, ensure_ascii=False))
                                break
                        else:
                            print("Unknown tool.")
                        continue
                    if not name:
                        continue
                    if name not in names:
                        print("Unknown tool. Type 'list'.")
                        continue
                    raw = await asyncio.to_thread(input, "JSON arguments [{}]> ")
                    arguments = json.loads(raw or "{}")
                    if not isinstance(arguments, dict):
                        print("Arguments must be a JSON object.")
                        continue
                    if name == "kafka_delete_topic":
                        answer = await asyncio.to_thread(input, "Confirm topic deletion (yes/no): ")
                        if answer.strip().lower() != "yes":
                            print("Cancelled.")
                            continue
                    result = await session.call_tool(name, arguments)
                    if result.isError:
                        print("MCP tool error:")
                    for item in result.content:
                        if item.type == "text":
                            try:
                                print(json.dumps(json.loads(item.text), indent=2, ensure_ascii=False))
                            except ValueError:
                                print(item.text)
                        else:
                            print(item.model_dump_json())
                except EOFError:
                    return
                except ValueError as exc:
                    print("Invalid JSON:", exc)
                except Exception as exc:
                    print("Tool call failed:", exc)


if __name__ == "__main__":
    asyncio.run(main())
