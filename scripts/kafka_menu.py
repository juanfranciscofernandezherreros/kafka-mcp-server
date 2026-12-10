"""Interactive Windows BAT companion, runs entirely inside the container."""
import argparse
import json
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


def run(tool, tools):
    if tool not in tools:
        raise RuntimeError("Tool not available: " + tool)
    schema = tools[tool]["inputSchema"]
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
