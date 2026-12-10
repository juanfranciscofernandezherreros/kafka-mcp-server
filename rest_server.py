"""Read-only MCP adapter for a Kafka REST Proxy topics endpoint."""
import json
import logging
import os
import ssl
from urllib.error import HTTPError, URLError
from urllib.parse import urljoin, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, HTTPSHandler, ProxyHandler, Request, build_opener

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


def fetch_topics(url, ignore_ssl=False, proxy_mode="environment"):
    """GET with devtools-kafka media types and explicit TLS policy."""
    url = topics_endpoint(url)
    base_origin = origin(url)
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
    opener = build_opener(proxy, NoRedirect(), HTTPSHandler(context=context))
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
        req = Request(current, headers={
            "Accept": ACCEPT_HEADER
        }, method="GET")
        with opener.open(req, timeout=30) as response:
            if response.status != 200:
                raise ValueError(f"REST Proxy HTTP {response.status}: expected 200")
            raw = response.read(16 * 1024 * 1024 + 1)
        if len(raw) > 16 * 1024 * 1024:
            raise ValueError("Topics response exceeds 16 MiB")
        data = json.loads(raw)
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


# Minimal stateless MCP Streamable HTTP transport (JSON response mode).
# No pip packages are needed for this read-only endpoint.
PROTOCOL = "2025-03-26"
TOOL = {
    "name": "kafka_list_topics",
    "description": "List all topics visible through the configured Kafka REST Proxy.",
    "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
    "annotations": {"readOnlyHint": True, "destructiveHint": False},
}


class MCPHandler(BaseHTTPRequestHandler):
    def reply(self, status, payload=None):
        data = b"" if payload is None else json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        if payload is not None:
            self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if data:
            self.wfile.write(data)

    def valid_endpoint(self):
        if self.path != "/mcp":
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
            result = {"tools": [TOOL]}
        elif method == "tools/call":
            if not isinstance(params, dict) or params.get("name") != TOOL["name"]:
                error = {"code": -32602, "message": "Unknown tool"}
            elif params.get("arguments", {}) != {}:
                error = {"code": -32602, "message": "This tool takes no arguments"}
            else:
                value = kafka_list_topics()
                result = {"content": [{"type": "text", "text": value}],
                          "isError": json.loads(value).get("status") != "success"}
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
