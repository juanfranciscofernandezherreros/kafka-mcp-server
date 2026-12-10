# Kafka MCP Server

Fork of [Joel-hanson/kafka-mcp-server](https://github.com/Joel-hanson/kafka-mcp-server) with a local Docker Compose deployment and bounded Kafka message searches.

## Quick start (Docker only)

```bash
git clone https://github.com/juanfranciscofernandezherreros/kafka-mcp-server.git
cd kafka-mcp-server
docker-compose up -d
```

With Docker Compose v2, use `docker compose up -d` instead. For subsequent code changes, rebuild using `docker compose up -d --build`.

| Service | From your computer | Inside Docker |
| --- | --- | --- |
| Kafka 3.9.1 (KRaft, one broker) | localhost:9092 | kafka:29092 |
| MCP (Streamable HTTP) | http://localhost:8888/mcp | http://kafka-mcp:8888/mcp |

Both published ports bind to loopback. Compose waits for Kafka's health check before launching MCP. The MCP container automatically loads `kafka.docker.properties`; no manual initialization or Python installation is required. Kafka data is persisted in the `kafka-data` volume.

```bash
docker compose ps
docker compose logs -f kafka-mcp
```

The MCP URL is a protocol endpoint, not a browser UI or REST endpoint. Open MCP Inspector on your host (Node.js/npm required for this optional client):

```bash
npx @modelcontextprotocol/inspector
```

Select Streamable HTTP and enter `http://localhost:8888/mcp`. Connect and list tools. Use an HTTP-capable MCP client on the same machine. Cloud-hosted clients cannot reach your local loopback address.

Example VS Code MCP configuration in `.vscode/mcp.json`:

```json
{
  "servers": {
    "kafka": {
      "type": "http",
      "url": "http://localhost:8888/mcp"
    }
  }
}
```

## Build troubleshooting

The MCP image uses a numeric non-root UID/GID (10001:10001), without running groupadd or useradd. Kafka uses PLAINTEXT and MCP uses HTTP on localhost; neither requires certificates.

If pip fails during image build with CERTIFICATE_VERIFY_FAILED because of an enterprise proxy, prefer an approved internal package mirror or properly configured trust store. If your organization explicitly permits bypassing package-server certificate verification and you cannot configure a CA, the following is an opt-in workaround for the image build only:

```bash
PIP_TRUSTED_HOST="pypi.org files.pythonhosted.org" docker compose build --no-cache kafka-mcp
docker compose up -d
```

### Windows (PowerShell or CMD)

Run these commands from the repository directory if pip fails with an SSL certificate verification error. Use this workaround only if your organization's security policy explicitly permits it.

**PowerShell:**

```powershell
git pull
$env:PIP_TRUSTED_HOST="pypi.org files.pythonhosted.org"
docker-compose build --no-cache kafka-mcp
docker-compose up -d
```

**Command Prompt (CMD):**

```cmd
git pull
set "PIP_TRUSTED_HOST=pypi.org files.pythonhosted.org"
docker-compose build --no-cache kafka-mcp
docker-compose up -d
```

For Docker Compose v2, replace `docker-compose` with `docker compose` in these commands.

### Persistent local configuration (optional)

Create a plain text file named exactly `.env` (not `.env.txt`) next to `docker-compose.yml`:

```dotenv
PIP_TRUSTED_HOST="pypi.org files.pythonhosted.org"
```

Then rebuild and start from either Windows shell:

```bash
docker-compose up -d --build
```

If necessary, force a fresh build with `docker-compose build --no-cache kafka-mcp` followed by `docker-compose up -d`.

This opt-in setting disables pip certificate verification for the specified hosts and weakens package download security. Prefer an approved package mirror or properly configured trust store. Do not commit the local .env file. If pip uses a different corporate package index, consult your IT team. This workaround does not fix SSL errors while Docker pulls base images from a registry; those must be addressed in Docker's registry/proxy configuration. Kafka and MCP remain local PLAINTEXT/HTTP services and do not require certificates.

After upgrading from an earlier version, run:

```bash
docker compose build --no-cache kafka-mcp
docker compose up -d
```

## Tools

| Tool | Purpose |
| --- | --- |
| kafka_initialize_connection | Load and validate a properties file (optional in Docker; fixed to the configured path) |
| kafka_list_topics | List topics |
| kafka_create_topic | Create a topic |
| kafka_delete_topic | Delete a topic (destructive) |
| kafka_get_topic_info | Inspect partitions, replicas and ISR |
| kafka_send_message | Produce a JSON message with optional string key |
| kafka_search_messages | Read/search retained messages by key, text, dotted JSON field, header or partition/offset |

Original Kafka resources and prompts remain available.

### Example workflow

In Inspector call `kafka_create_topic` with:

```json
{"name":"orders","partitions":3,"replication_factor":1}
```

Then `kafka_send_message`:

```json
{"topic":"orders","key":"12345","message":{"orderId":"12345","status":"CREATED"}}
```

Then `kafka_search_messages`:

```json
{"topic":"orders","field":"orderId","value":"12345","lookback_minutes":60}
```

Other search arguments (same tool):

| Search | Arguments (in addition to topic) |
| --- | --- |
| Exact key | `"key":"12345"` |
| Text substring | `"text":"CREATED"` |
| Nested JSON field | `"field":"order.id","value":"12345"` |
| Exact header | `"header":"correlationId","header_value":"abc-123"` |
| Exact offset | `"partition":0,"offset":42` |
| Read recent records | `"lookback_minutes":15,"limit":10` |

Filters combine with AND. The default lookback is 60 minutes (1–10080 allowed), with at most 10,000 inspected records (up to 100,000) and 10 returned matches (up to 20). Results are in scan order, not globally sorted by timestamp. Exact partition/offset ignores the lookback. Values and keys are decoded as UTF-8; JSON values are parsed when possible. Large values and headers are truncated. Avro/Protobuf decoding is not supported.

Searches use a separate manually assigned consumer with no consumer group or automatic offset commits. They stop at the snapshot of partition end offsets, a scan/result limit or the 15-second polling budget (Kafka metadata/network requests may take additional time). If `complete` is false, `stop_reason` indicates a partial scan; zero matches is not proof of absence. Kafka has no arbitrary payload index, so searches are bounded scans, not database queries. Only retained messages can be found.

## Corporate Kafka REST Proxy (read-only)

To list topics from a corporate REST Proxy instead of the local broker, configure the endpoint in your ignored local .env file and follow [TEST_LIST_TOPICS.md](TEST_LIST_TOPICS.md). Start the separate REST Compose project; it exposes only kafka_list_topics and does not start a local Kafka broker.

## Smoke test

See [TESTING.md](TESTING.md) for the complete Windows PowerShell/CMD validation guide, expected results, manual MCP Inspector tests and troubleshooting.

With the stack running and healthy:

```bash
docker compose exec -T kafka-mcp python - < scripts/smoke_test.py
```

The test creates a uniquely named temporary topic, publishes two messages, verifies searches by key, JSON field, text and exact offset, and deletes that test topic.

## Manual Python / stdio (optional)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python server.py
```

Set `KAFKA_CONFIG_FILE` to an absolute path to `kafka.properties` to initialize automatically, or invoke `kafka_initialize_connection` from the client. This host-side file uses `localhost:9092`. For manual inspection, use `mcp dev server.py`.

## Stop / reset

```bash
docker compose down
```

Use `docker compose down -v` only if you intend to delete all local Kafka data.

## Security

Development only: plaintext Kafka and unauthenticated MCP. Keep ports local. The original write/delete tools are enabled; do not connect this deployment to production or expose it to untrusted clients. For production use authenticated transport, TLS, Kafka ACLs, a maintained MCP SDK, audit logs, read-only credentials for searches and data redaction. Kafka connection settings for SASL/SSL must use kafka-python option names, e.g. `security_protocol`, `sasl_mechanism`, `sasl_plain_username`, `sasl_plain_password`, and `ssl_cafile`. Do not commit credentials.

## Files

- `docker-compose.yml`: Kafka and MCP services, listener configuration, health checks and persistence
- `Dockerfile`: Python runtime
- `kafka.docker.properties`: container broker connection
- `kafka.properties`: original host broker connection
- `server.py`: MCP tools, resources, prompts and transport configuration
- `kafka_utils.py`: original Kafka operations
- `kafka_search.py`: bounded read-only searches
- `scripts/smoke_test.py`: HTTP integration smoke test

## Resources

- [Original project](https://github.com/Joel-hanson/kafka-mcp-server)
- [MCP protocol](https://modelcontextprotocol.io/)
- [Python MCP SDK](https://github.com/modelcontextprotocol/python-sdk)
