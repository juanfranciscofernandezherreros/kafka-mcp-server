"""Read-only MCP adapter for a Kafka REST Proxy topics endpoint."""
import json
import logging
import os
import ssl
from urllib.error import HTTPError, URLError
from urllib.parse import urljoin, urlsplit
from urllib.request import HTTPRedirectHandler, HTTPSHandler, Request, build_opener

from mcp.server.fastmcp import FastMCP

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("kafka-rest-mcp")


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


def fetch_topics(url, ignore_ssl=False):
    """GET only: support REST Proxy v2 arrays and v3 paginated topic objects."""
    base_origin = origin(url)
    context = ssl.create_default_context()
    if ignore_ssl:
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        logger.warning("TLS certificate verification disabled for REST Proxy")
    opener = build_opener(NoRedirect(), HTTPSHandler(context=context))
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
            "Accept": "application/vnd.kafka.v2+json, application/json"
        }, method="GET")
        with opener.open(req, timeout=30) as response:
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


mcp = FastMCP("Kafka REST MCP (read-only)",
              host=os.getenv("MCP_HOST", "127.0.0.1"),
              port=int(os.getenv("MCP_PORT", "8888")))


@mcp.tool()
def kafka_list_topics() -> str:
    """List every topic returned by the configured Kafka REST Proxy. Read-only."""
    try:
        url = os.environ.get("KAFKA_REST_TOPICS_URL", "").strip()
        flag = os.getenv("KAFKA_REST_IGNORE_SSL", "false").strip().lower()
        if flag not in ("true", "false"):
            raise ValueError("KAFKA_REST_IGNORE_SSL must be true or false")
        topics = fetch_topics(url, ignore_ssl=flag == "true")
        return json.dumps({"status": "success", "count": len(topics), "topics": topics},
                          ensure_ascii=False)
    except HTTPError as exc:
        error = f"REST Proxy HTTP {exc.code}: {exc.reason}"
    except URLError as exc:
        error = f"REST Proxy connection error: {exc.reason}"
    except (ValueError, OSError) as exc:
        error = str(exc)
    return json.dumps({"status": "error", "message": error}, ensure_ascii=False)


if __name__ == "__main__":
    mcp.run(transport="streamable-http")
