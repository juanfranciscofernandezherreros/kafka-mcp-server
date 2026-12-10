"""Interactive Windows BAT companion, runs entirely inside the container."""
import argparse
import json
import html
import re
import sys
import uuid
from datetime import datetime
from pathlib import Path
from list_rest_topics import rpc, PROTOCOL


def connect():
    r = rpc("initialize", {"protocolVersion": PROTOCOL, "capabilities": {},
                           "clientInfo": {"name": "kafka-menu", "version": "1.0"}}, 1)
    if r.get("serverInfo", {}).get("name") != "kafka-rest-mcp":
        raise RuntimeError("Not the REST MCP")
    rpc("notifications/initialized")
    return {t["name"]: t for t in rpc("tools/list", {}, 2)["tools"]}


def prompt(name, spec, required):
    label = name
    if "enum" in spec:
        label += " (" + "/".join(spec["enum"]) + ")"
    if not required:
        label += " [Enter=default]"
    while True:
        raw = input(label + ": ")
        if not raw and not required:
            return False, None
        try:
            if spec.get("type") == "integer":
                value = int(raw)
                if not spec.get("minimum", value) <= value <= spec.get("maximum", value):
                    raise ValueError("outside range")
            elif spec.get("type") == "string":
                value = raw
                if not value:
                    raise ValueError("required")
            else:
                value = json.loads(raw)
            if "enum" in spec and value not in spec["enum"]:
                raise ValueError("invalid option")
            return True, value
        except ValueError as exc:
            print("Invalid input:", exc)


def dashboard(result):
    rows = result.get("topics", [])
    good = [r for r in rows if r.get("status") == "success"]
    max_count = max([r["estimated_messages"] for r in good] + [1])
    table = []
    for r in rows:
        name = html.escape(r["topic"])
        count = r.get("estimated_messages")
        if count is None:
            table.append(f"<tr><td>{name}</td><td>N/A</td><td>{html.escape(r.get('message', 'Unavailable'))}</td></tr>")
        else:
            width = 100 * count / max_count
            table.append(f"<tr><td>{name}</td><td>{count:,}</td><td><div class='bar' style='width:{width:.2f}%'></div></td></tr>")
    status = html.escape(result.get("status", "unknown"))
    total = result.get("estimated_messages")
    summary = f"Estimated messages: {total:,}" if total is not None else f"Partial known subtotal: {result.get('known_subtotal', 0):,}"
    doc = ("<!doctype html><meta charset='utf-8'><title>Kafka MCP dashboard</title>"
           "<style>body{font:16px system-ui;margin:32px;color:#17233b;background:#f8fafc}"
           "table{border-collapse:collapse;width:100%;background:white}td,th{padding:10px;border-bottom:1px solid #dce3ed;text-align:left}"
           ".bar{height:16px;background:#3575a8;border-radius:4px}td:last-child{width:45%}</style>"
           "<h1>Kafka MCP dashboard</h1>"
           f"<p>Status: {status} | Topics counted: {len(good)}/{len(rows)} | {summary}</p>"
           "<p>Offset-range estimates, not exact message counts. Snapshot is not simultaneous.</p>"
           "<table><thead><tr><th>Topic</th><th>Estimated messages</th><th>Relative count / error</th></tr></thead><tbody>"
           + "".join(table) + "</tbody></table>")
    name = "dashboard-" + datetime.now().strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:8] + ".html"
    with (Path("/app/exports") / name).open("x", encoding="utf-8") as f:
        f.write(doc)
    return "exports/" + name


def global_search(tool, schema):
    _, mode = prompt("mode", schema["properties"]["mode"], True)
    args = {"mode": mode}
    if mode == "field":
        _, args["field"] = prompt("field", {"type": "string"}, True)
    if mode == "text":
        _, args["query"] = prompt("text", {"type": "string"}, True)
    elif mode == "date":
        _, start = prompt("start (ISO 8601 with timezone)", {"type": "string"}, True)
        _, end = prompt("end (ISO 8601 with timezone)", {"type": "string"}, True)
        args["query"] = {"start": start, "end": end}
        present, field = prompt("timestamp_field", {"type": "string"}, False)
        if present:
            args["query"]["timestamp_field"] = field
    else:
        print("Exact JSON value: for a string type \"123\", for a number type 123.")
        _, args["query"] = prompt("query", {}, True)
    for name in ("topic_prefix", "limit", "scan_offsets", "format", "max_topics", "seconds_per_topic"):
        present, value = prompt(name, schema["properties"][name], False)
        if present:
            args[name] = value
    attempted = scanned = matches = incomplete = 0
    selected = None
    cursor = None
    pages = 0
    while True:
        pages += 1
        print(f"\nSearching page {pages} (bounded search)...", flush=True)
        page_args = dict(args)
        if cursor is not None:
            page_args["after_topic"] = cursor
        response = rpc("tools/call", {"name": tool, "arguments": page_args}, pages + 10)
        result = json.loads(response["content"][0]["text"])
        if response.get("isError") or result.get("status") == "error":
            print(json.dumps(result, ensure_ascii=False, indent=2))
            return 1
        selected = result["selected_topics"]
        attempted += result["attempted_topics"]
        scanned += result["scanned"]
        matches += result["match_count"]
        for row in result["topics"]:
            if row["status"] != "success" or not row.get("complete"):
                incomplete += 1
            print(f"{row['topic']} | {row['status']} | matches={row['match_count']} | scanned={row['scanned']}", flush=True)
            print(json.dumps(row, ensure_ascii=False, indent=2))
        next_cursor = result.get("next_after_topic")
        if not next_cursor:
            if result["attempted_topics"] != result["remaining_at_start"]:
                incomplete += 1
                print("Search stopped before all remaining topics were attempted.")
            break
        if cursor is not None and next_cursor <= cursor:
            print("Invalid continuation cursor; stopping.")
            incomplete += 1
            break
        cursor = next_cursor
        if pages >= 1000:
            print("Page safety limit reached; remaining topics not searched.")
            incomplete += 1
            break
    print(f"\nTopics attempted: {attempted}; currently selected: {selected}; incomplete/error: {incomplete}")
    print(f"Records inspected: {scanned}; matches returned: {matches}")
    print("Recent offset windows only; no match is not proof of absence.")
    return 1 if incomplete else 0


def run(tool, tools):
    if tool not in tools:
        raise RuntimeError("Tool not available: " + tool)
    schema = tools[tool]["inputSchema"]
    if tool == "kafka_search_all_topics":
        return global_search(tool, schema)
    args = {}
    print("\n" + tool + " — " + tools[tool]["description"])
    print("JSON arguments such as key/value: strings require quotes, e.g. \"123\".")
    for name, spec in schema.get("properties", {}).items():
        if name == "confirmation":
            continue
        present, value = prompt(name, spec, name in schema.get("required", []))
        if present:
            args[name] = value
    if tool == "kafka_send_avro_message":
        print(json.dumps(args, ensure_ascii=False, indent=2))
        expected = "PUBLICAR " + args["topic"]
        if input("Type exactly " + expected + " to publish one record: ") != expected:
            print("Cancelled; no publication.")
            return 0
        args["confirmation"] = expected
    response = rpc("tools/call", {"name": tool, "arguments": args}, 3)
    result = json.loads(response["content"][0]["text"])
    if tool == "kafka_export_messages" and "export" in result:
        ext = result.get("format")
        if ext not in ("json", "csv"):
            raise RuntimeError("Unexpected export format")
        directory = Path("/app/exports")
        name = "kafka-" + datetime.now().strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:8] + "." + ext
        with (directory / name).open("x", encoding="utf-8", newline="") as output:
            output.write(result.pop("export"))
        result["local_file"] = "exports/" + name
    if tool == "kafka_monitor" and "topics" in result:
        result["local_dashboard"] = dashboard(result)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    if response.get("isError") or result.get("status") != "success":
        return 1
    return 0


MENU = [
    ("Listar topics", "kafka_list_topics"),
    ("Contar todos los topics", "kafka_count_all_topics"),
    ("Contar un topic", "kafka_count_messages"),
    ("Particiones y offsets", "kafka_get_topic_partitions"),
    ("Ultimos mensajes", "kafka_get_latest_messages"),
    ("Buscar por clave", "kafka_search_by_key"),
    ("Buscar por campo JSON", "kafka_search_by_field"),
    ("Buscar por texto", "kafka_search_by_text"),
    ("Buscar por fecha", "kafka_search_by_date"),
    ("Leer por offset", "kafka_get_message"),
    ("Listar schemas", "kafka_list_schemas"),
    ("Consultar schema", "kafka_get_schema"),
    ("Versiones de schema", "kafka_schema_versions"),
    ("Comparar schemas", "kafka_compare_schemas"),
    ("Configuracion topic", "kafka_get_topic_config"),
    ("Grupos consumidores", "kafka_list_consumer_groups"),
    ("Consumer lag", "kafka_get_consumer_lag"),
    ("Ritmo de publicacion", "kafka_get_message_rate"),
    ("Monitorizar", "kafka_monitor"),
    ("Exportar mensajes", "kafka_export_messages"),
    ("Generar dummy Avro", "kafka_generate_dummy"),
    ("Validar Avro", "kafka_validate_avro"),
    ("Publicar Avro (opt-in)", "kafka_send_avro_message"),
    ("Buscar en todos los topics", "kafka_search_all_topics"),
    ("Diagnosticar conexiones y permisos", "kafka_diagnose_endpoints"),
]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("tool", nargs="?", default="menu")
    args = parser.parse_args()
    tools = connect()
    if args.tool != "menu":
        return run(args.tool, tools)
    while True:
        print("\nKAFKA MCP - MENU")
        for i, (label, _) in enumerate(MENU, 1):
            print(f"{i:2}. {label}")
        print(" 0. Salir")
        choice = input("Operacion: ").strip()
        if choice == "0":
            return 0
        if not choice.isdigit() or not 1 <= int(choice) <= len(MENU):
            continue
        try:
            run(MENU[int(choice)-1][1], tools)
        except (RuntimeError, ValueError, OSError, KeyError) as exc:
            print("ERROR:", exc)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (RuntimeError, ValueError, OSError, KeyError, EOFError) as exc:
        print("ERROR:", exc, file=sys.stderr)
        sys.exit(1)
