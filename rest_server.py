"""Read-only MCP adapter for a Kafka REST Proxy topics endpoint."""
import json
import logging
import os
import ssl
import re
import time
import sys
from pathlib import Path
from rest_features import build_tools
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urljoin, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, HTTPSHandler, HTTPCookieProcessor, ProxyHandler, Request, build_opener
from http.cookiejar import CookieJar

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("kafka-rest-mcp")
# Same media types as devtools-kafka KafkaRestProxyClientService.listTopics.
ACCEPT_HEADER = "application/vnd.kafka.v2+json, application/vnd.kafka+json, application/json"


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def origin(url):
    parsed = urlsplit(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise ValueError("Configure a valid HTTP(S) topics endpoint")
    if parsed.username or parsed.password or parsed.fragment:
        raise ValueError("Do not put credentials or fragments in the topics URL")
    return (parsed.scheme, parsed.hostname, parsed.port or
            (443 if parsed.scheme == "https" else 80))


def topics_endpoint(url):
    """Accept the REST Proxy base URL or the complete /topics endpoint."""
    origin(url)
    parsed = urlsplit(url)
    path = parsed.path.rstrip("/")
    if not path.endswith("/topics"):
        path += "/topics"
    return urlunsplit((parsed.scheme, parsed.netloc, path, parsed.query, ""))


def rest_opener(ignore_ssl=False, proxy_mode="environment"):
    """Reuse the working devtools-kafka-compatible HTTP/TLS configuration."""
    if proxy_mode not in ("environment", "direct"):
        raise ValueError("KAFKA_REST_PROXY_MODE must be environment or direct")
    if ignore_ssl:
        # Explicit opt-in; do not load a CA store that may not be available.
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        logger.warning("TLS certificate verification disabled for REST Proxy")
    else:
        context = ssl.create_default_context()
    # Java's HttpClient uses its default ProxySelector; Python normally honors
    # environment proxy settings. Allow explicit direct routing when approved.
    proxy = ProxyHandler({}) if proxy_mode == "direct" else ProxyHandler()
    return build_opener(proxy, NoRedirect(), HTTPSHandler(context=context), HTTPCookieProcessor(CookieJar()))

def get_json(opener, url, deadline=None):
    timeout = 30
    if deadline is not None:
        timeout = min(timeout, deadline - time.monotonic())
        if timeout <= 0:
            raise TimeoutError("Offset query time budget exceeded")
    req = Request(url, headers={"Accept": ACCEPT_HEADER}, method="GET")
    with opener.open(req, timeout=timeout) as response:
        if response.status != 200:
            raise ValueError(f"REST Proxy HTTP {response.status}: expected 200")
        raw = response.read(16 * 1024 * 1024 + 1)
    if len(raw) > 16 * 1024 * 1024:
        raise ValueError("REST response exceeds 16 MiB")
    try:
        return json.loads(raw)
    except (ValueError, UnicodeError) as exc:
        raise ValueError("HTTP response is not valid JSON; check the configured REST endpoint") from exc


def fetch_topics(url, ignore_ssl=False, proxy_mode="environment", deadline=None):
    """GET with devtools-kafka media types and explicit TLS policy."""
    url = topics_endpoint(url)
    base_origin = origin(url)
    opener = rest_opener(ignore_ssl, proxy_mode)
    logger.info("REST topics request: GET /topics; TLS verify=%s; proxy mode=%s",
                not ignore_ssl, proxy_mode)
    seen = set()
    topics = set()
    current = url
    while current:
        if current in seen or len(seen) >= 1000:
            raise ValueError("Pagination loop or page limit; no complete listing available")
        if origin(current) != base_origin:
            raise ValueError("Pagination changed origin; refusing request")
        seen.add(current)
        data = get_json(opener, current, deadline)
        if isinstance(data, list):
            rows, next_page = data, None
        elif isinstance(data, dict) and isinstance(data.get("data"), list):
            rows = data["data"]
            metadata = data.get("metadata") or {}
            if not isinstance(metadata, dict):
                raise ValueError("Invalid REST pagination metadata")
            next_page = metadata.get("next")
        else:
            raise ValueError("Unexpected topics response; expected a topic array or data list")
        for row in rows:
            name = row if isinstance(row, str) else (
                row.get("topic_name") if isinstance(row, dict) else None)
            if not isinstance(name, str) or not name:
                raise ValueError("Invalid topic entry in REST response")
            topics.add(name)
        if next_page is not None and not isinstance(next_page, str):
            raise ValueError("Invalid next page URL")
        current = urljoin(current, next_page) if next_page else None
    return sorted(topics)


def kafka_list_topics() -> str:
    """List every topic returned by the configured Kafka REST Proxy. Read-only."""
    try:
        url = os.environ.get("KAFKA_REST_TOPICS_URL", "").strip()
        flag = os.getenv("KAFKA_REST_IGNORE_SSL", "false").strip().lower()
        if flag not in ("true", "false"):
            raise ValueError("KAFKA_REST_IGNORE_SSL must be true or false")
        proxy_mode = os.getenv("KAFKA_REST_PROXY_MODE", "environment").strip().lower()
        topics = fetch_topics(url, ignore_ssl=flag == "true", proxy_mode=proxy_mode)
        return json.dumps({"status": "success", "count": len(topics), "topics": topics},
                          ensure_ascii=False)
    except HTTPError as exc:
        error = f"REST Proxy HTTP {exc.code}: {exc.reason}"
    except URLError as exc:
        error = f"REST Proxy connection error: {exc.reason}"
        if isinstance(exc.reason, ssl.SSLCertVerificationError):
            error += ("; TLS certificate verification failed. Check the trusted CA "
                      "or the explicitly authorized KAFKA_REST_IGNORE_SSL setting "
                      "inside the running container.")
    except (ValueError, OSError) as exc:
        error = str(exc)
    return json.dumps({"status": "error", "message": error}, ensure_ascii=False)



def rest_config():
    url = topics_endpoint(os.getenv("KAFKA_REST_TOPICS_URL", "").strip())
    flag = os.getenv("KAFKA_REST_IGNORE_SSL", "false").strip().lower()
    if flag not in ("true", "false"):
        raise ValueError("KAFKA_REST_IGNORE_SSL must be true or false")
    return url, flag == "true", os.getenv("KAFKA_REST_PROXY_MODE", "environment").strip().lower()


def child_url(base, *segments):
    p = urlsplit(base)
    path = p.path.rstrip("/") + "/" + "/".join(quote(str(v), safe="") for v in segments)
    return urlunsplit((p.scheme, p.netloc, path, p.query, ""))


def describe_error(exc):
    if isinstance(exc, HTTPError):
        code = None
        try:
            raw = exc.read(65536)
            body = json.loads(raw)
            if isinstance(body, dict) and type(body.get("error_code")) is int:
                code = body["error_code"]
        except (ValueError, OSError):
            pass
        finally:
            exc.close()
        suffix = f" (Kafka error_code={code})" if code is not None else ""
        return f"HTTP {exc.code}: {exc.reason}{suffix}"
    if isinstance(exc, URLError):
        return f"REST Proxy connection error: {exc.reason}"
    return str(exc)


def topic_offsets(url, opener, topic, deadline):
    if not isinstance(topic, str) or not re.fullmatch(r"[A-Za-z0-9._-]{1,249}", topic) or topic in (".", ".."):
        raise ValueError("Invalid Kafka topic name")
    endpoint = child_url(url, topic, "partitions")
    try:
        partitions = get_json(opener, endpoint, deadline)
    except (ValueError, OSError) as exc:
        raise ValueError("Partition listing: " + describe_error(exc)) from exc
    if not isinstance(partitions, list) or not partitions:
        raise ValueError("Expected a non-empty REST v2 partition array")
    ids = []
    for p in partitions:
        n = p.get("partition") if isinstance(p, dict) else None
        if type(n) is not int or n < 0 or n in ids:
            raise ValueError("Invalid or duplicate partition ID")
        ids.append(n)
    result = []
    for n in sorted(ids):
        try:
            offsets = get_json(opener, child_url(endpoint, n, "offsets"), deadline)
            if not isinstance(offsets, dict):
                raise ValueError("Expected offsets object")
            begin, end = offsets.get("beginning_offset"), offsets.get("end_offset")
            if type(begin) is not int or type(end) is not int or not 0 <= begin <= end:
                raise ValueError("Invalid beginning_offset/end_offset")
            result.append({"partition": n, "beginning_offset": begin,
                           "end_offset": end, "estimated_messages": end - begin})
        except (ValueError, OSError) as exc:
            raise ValueError(f"Partition {n} offsets: " + describe_error(exc)) from exc
    return {"status": "success", "topic": topic, "partition_count": len(result),
            "estimated_messages": sum(p["estimated_messages"] for p in result),
            "partitions": result, "method": "end_offset - beginning_offset"}


def count_topic(topic):
    try:
        url, ignore_ssl, proxy_mode = rest_config()
        return topic_offsets(url, rest_opener(ignore_ssl, proxy_mode), topic, time.monotonic() + 90)
    except (ValueError, OSError) as exc:
        return {"status": "error", "topic": topic, "estimated_messages": None,
                "message": describe_error(exc)}


def count_all_topics():
    # Bound one MCP invocation; the CLI counts topics individually for larger clusters.
    deadline = time.monotonic() + 90
    try:
        url, ignore_ssl, proxy_mode = rest_config()
        topics = fetch_topics(url, ignore_ssl, proxy_mode, deadline)
        opener = rest_opener(ignore_ssl, proxy_mode)
    except (ValueError, OSError) as exc:
        return {"status": "error", "message": describe_error(exc)}
    rows = []
    for topic in topics:
        try:
            if time.monotonic() >= deadline:
                raise TimeoutError("Batch time budget exceeded; use individual topic queries")
            row = topic_offsets(url, opener, topic, deadline)
            row.pop("partitions")
        except (ValueError, OSError) as exc:
            row = {"status": "error", "topic": topic, "estimated_messages": None,
                   "message": describe_error(exc)}
        rows.append(row)
    ok = [r for r in rows if r["status"] == "success"]
    subtotal = sum(r["estimated_messages"] for r in ok)
    return {"status": "success" if len(ok) == len(rows) else "partial",
            "topic_count": len(rows), "counted_topics": len(ok),
            "estimated_messages": subtotal if len(ok) == len(rows) else None,
            "known_subtotal": subtotal, "topics": rows}


# Minimal stateless MCP Streamable HTTP transport (JSON response mode).
# No pip packages are needed for this read-only endpoint.
PROTOCOL = "2025-03-26"
TOOL = {
    "name": "kafka_list_topics",
    "description": "List all topics visible through the configured Kafka REST Proxy.",
    "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
    "annotations": {"readOnlyHint": True, "destructiveHint": False},
}

TOPIC_ARGUMENT = {"type": "object", "properties": {"topic": {"type": "string"}},
                  "required": ["topic"], "additionalProperties": False}
TOOLS = [TOOL] + [
    {"name": name, "description": description, "inputSchema": schema,
     "annotations": {"readOnlyHint": True, "destructiveHint": False}}
    for name, description, schema in [
        ("kafka_count_messages", "Estimate retained messages of one topic using REST v2 offset ranges.", TOPIC_ARGUMENT),
        ("kafka_get_topic_partitions", "Get partition IDs and beginning/end offsets for one topic.", TOPIC_ARGUMENT),
        ("kafka_count_all_topics", "Estimate retained messages of visible topics; bounded batch, explicit partial results.", TOOL["inputSchema"]),
    ]
]
EXTRA_TOOLS, EXTRA_HANDLERS = build_tools(sys.modules[__name__])
TOOLS += EXTRA_TOOLS
TOOL_NAMES = {tool["name"] for tool in TOOLS}
SCHEMAS = {tool["name"]: tool["inputSchema"] for tool in TOOLS}


def validate_args(name, args):
    schema = SCHEMAS[name]
    if not isinstance(args, dict):
        raise ValueError("Arguments must be an object")
    if set(args) - schema["properties"].keys() or set(schema.get("required", [])) - args.keys():
        raise ValueError("Unknown or missing arguments")
    for key, value in args.items():
        spec = schema["properties"][key]
        if spec.get("type") == "string" and (not isinstance(value, str) or len(value) < spec.get("minLength", 0)):
            raise ValueError("Invalid string argument: " + key)
        if spec.get("type") == "integer" and (type(value) is not int or not spec.get("minimum", value) <= value <= spec.get("maximum", value)):
            raise ValueError("Invalid integer argument: " + key)
        if "enum" in spec and value not in spec["enum"]:
            raise ValueError("Invalid option: " + key)


def call_extra(name, args):
    try:
        validate_args(name, args)
        return EXTRA_HANDLERS[name](**args)
    except (ValueError, OSError, TypeError, KeyError, IndexError) as exc:
        return {"status": "error", "message": describe_error(exc)}



class MCPHandler(BaseHTTPRequestHandler):
    def reply(self, status, payload=None):
        data = b"" if payload is None else json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        if payload is not None:
            self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        if data:
            self.wfile.write(data)

    def valid_endpoint(self, path="/mcp"):
        if self.path != path:
            self.reply(404)
            return False
        # Reject browser origins and hosts outside the loopback deployment.
        port = self.server.server_port
        if self.headers.get("Host", "").lower() not in {
            f"localhost:{port}", f"127.0.0.1:{port}", f"[::1]:{port}",
        }:
            self.reply(403)
            return False
        browser_origin = self.headers.get("Origin")
        if browser_origin and browser_origin not in {
            f"http://localhost:{port}", f"http://127.0.0.1:{port}",
            f"http://[::1]:{port}",
        }:
            self.reply(403)
            return False
        return True

    def do_GET(self):
        if self.path in ("/", "/ui", "/ui/"):
            if not self.valid_endpoint(self.path):
                return
            try:
                data = Path(__file__).with_name("kafka_ui.html").read_bytes()
            except OSError:
                self.reply(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Security-Policy", "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'")
            self.end_headers()
            self.wfile.write(data)
            return
        if self.valid_endpoint():
            self.reply(405)  # Server-initiated SSE is not supported or required.

    def do_DELETE(self):
        if self.valid_endpoint():
            self.reply(405)  # No server-managed sessions.

    def do_POST(self):
        if not self.valid_endpoint():
            return
        if self.headers.get_content_type() != "application/json":
            self.reply(415)
            return
        version = self.headers.get("MCP-Protocol-Version")
        if version and version != PROTOCOL:
            self.reply(400)
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 1024 * 1024:
                self.reply(400)
                return
            request = json.loads(self.rfile.read(size))
        except (ValueError, UnicodeError):
            self.reply(400, {"jsonrpc": "2.0", "id": None,
                             "error": {"code": -32700, "message": "Parse error"}})
            return
        if not isinstance(request, dict) or request.get("jsonrpc") != "2.0":
            self.reply(400, {"jsonrpc": "2.0", "id": None,
                             "error": {"code": -32600, "message": "Invalid request"}})
            return
        if "id" not in request:
            self.reply(202)
            return
        method = request.get("method")
        params = request.get("params", {})
        result = None
        error = None
        if method == "initialize":
            result = {"protocolVersion": PROTOCOL, "capabilities": {"tools": {}},
                      "serverInfo": {"name": "kafka-rest-mcp", "version": "1.0.0"}}
        elif method == "ping":
            result = {}
        elif method == "tools/list":
            result = {"tools": TOOLS}
        elif method == "tools/call":
            name = params.get("name") if isinstance(params, dict) else None
            args = params.get("arguments", {}) if isinstance(params, dict) else None
            if not isinstance(name, str) or name not in TOOL_NAMES:
                error = {"code": -32602, "message": "Unknown tool"}
            elif name in ("kafka_list_topics", "kafka_count_all_topics") and args != {}:
                error = {"code": -32602, "message": "This tool takes no arguments"}
            elif name in ("kafka_count_messages", "kafka_get_topic_partitions") and (
                    not isinstance(args, dict) or set(args) != {"topic"} or
                    not isinstance(args["topic"], str)):
                error = {"code": -32602, "message": "A topic string is required"}
            else:
                if name == "kafka_list_topics":
                    value = kafka_list_topics()
                elif name == "kafka_count_all_topics":
                    value = json.dumps(count_all_topics(), ensure_ascii=False)
                elif name in EXTRA_HANDLERS:
                    value = json.dumps(call_extra(name, args), ensure_ascii=False)
                else:
                    value = json.dumps(count_topic(args["topic"]), ensure_ascii=False)
                result = {"content": [{"type": "text", "text": value}],
                          "isError": json.loads(value).get("status") == "error"}
        else:
            error = {"code": -32601, "message": "Method not found"}
        response = {"jsonrpc": "2.0", "id": request["id"]}
        if error is not None:
            response["error"] = error
        else:
            response["result"] = result
        self.reply(200, response)


if __name__ == "__main__":
    host = os.getenv("MCP_HOST", "127.0.0.1")
    port = int(os.getenv("MCP_PORT", "8888"))
    logger.info("REST Proxy KAFKA_REST_IGNORE_SSL=%s",
                os.getenv("KAFKA_REST_IGNORE_SSL", "false"))
    logger.info("REST Proxy KAFKA_REST_PROXY_MODE=%s",
                os.getenv("KAFKA_REST_PROXY_MODE", "environment"))
    logger.info("MCP listening on http://%s:%s/mcp (no pip dependencies)", host, port)
    ThreadingHTTPServer((host, port), MCPHandler).serve_forever()
