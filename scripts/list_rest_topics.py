"""Dependency-free MCP HTTP client for the read-only topics tool."""
import argparse
import json
from urllib.request import ProxyHandler, Request, build_opener

URL = "http://127.0.0.1:8888/mcp"
PROTOCOL = "2025-03-26"


def rpc(method, params=None, request_id=None):
    body = {"jsonrpc": "2.0", "method": method}
    if params is not None:
        body["params"] = params
    if request_id is not None:
        body["id"] = request_id
    req = Request(URL, data=json.dumps(body).encode("utf-8"), headers={
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
        "MCP-Protocol-Version": PROTOCOL,
    }, method="POST")
    # Local MCP must not go through an enterprise HTTP proxy.
    with build_opener(ProxyHandler({})).open(req, timeout=120) as response:
        if request_id is None:
            if response.status != 202:
                raise RuntimeError(f"Unexpected notification status: {response.status}")
            return None
        data = json.load(response)
    if "error" in data:
        raise RuntimeError(str(data["error"]))
    if data.get("id") != request_id:
        raise RuntimeError("Unexpected JSON-RPC response ID")
    return data["result"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tools-only", action="store_true",
                        help="Check MCP startup without contacting Kafka REST Proxy")
    args = parser.parse_args()
    initialized = rpc("initialize", {
        "protocolVersion": PROTOCOL, "capabilities": {},
        "clientInfo": {"name": "list-rest-topics", "version": "1.0.0"},
    }, 1)
    if initialized["protocolVersion"] != PROTOCOL:
        raise RuntimeError("Unsupported MCP protocol version")
    rpc("notifications/initialized")
    tools = rpc("tools/list", {}, 2)["tools"]
    if {t["name"] for t in tools} != {"kafka_list_topics"}:
        raise RuntimeError("Not the read-only REST MCP. Check Compose mode.")
    if args.tools_only:
        print("PASS: MCP is running; kafka_list_topics is available")
        return
    result = rpc("tools/call", {"name": "kafka_list_topics", "arguments": {}}, 3)
    data = json.loads(result["content"][0]["text"])
    if result.get("isError") or data.get("status") != "success":
        raise RuntimeError(data.get("message", str(data)))
    topics = data["topics"]
    if not isinstance(topics, list) or not all(isinstance(t, str) for t in topics):
        raise RuntimeError("Invalid topics response")
    if data["count"] != len(topics) or topics != sorted(set(topics)):
        raise RuntimeError("Invalid count, order or duplicate topics")
    print(f"Total topics: {len(topics)}")
    for topic in topics:
        print(topic)
    print("PASS: kafka_list_topics via REST Proxy")


if __name__ == "__main__":
    main()
