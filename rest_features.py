"""Extended Kafka REST tools. Standard library only, no new dependencies."""
import csv
import io
import json
import os
import re
import time
import uuid
from datetime import datetime, timezone
from urllib.parse import urlsplit, urlunsplit, urlencode, urljoin
from urllib.request import Request

V2 = "application/vnd.kafka.v2+json"
AVRO = "application/vnd.kafka.avro.v2+json"
REGISTRY = "application/json"  # Same Accept header as devtools-kafka
MISSING = object()
NOTE = "Bounded scan; no match is not proof of absence. No application offsets are committed."


def build_tools(core):
    """Return tool definitions and handlers using the existing working transport."""
    tools, handlers = [], {}

    def add(name, description, props, required, fn, write=False):
        tools.append({"name": name, "description": description,
                      "inputSchema": {"type": "object", "properties": props,
                                      "required": required, "additionalProperties": False},
                      "annotations": {"readOnlyHint": not write, "destructiveHint": False,
                                      "idempotentHint": not write}})
        handlers[name] = fn

    def request(opener, url, method="GET", body=None, accept=None, content_type=V2, deadline=None):
        timeout = min(25, deadline - time.monotonic()) if deadline else 25
        if timeout <= 0:
            raise TimeoutError("Operation time budget exceeded")
        headers = {"Accept": accept or core.ACCEPT_HEADER}
        raw = None
        if method in ("POST", "DELETE"):
            headers["Content-Type"] = content_type
        if body is not None:
            raw = json.dumps(body, ensure_ascii=False, allow_nan=False).encode("utf-8")
        with opener.open(Request(url, data=raw, headers=headers, method=method), timeout=timeout) as response:
            data = response.read(8 * 1024 * 1024 + 1)
        if len(data) > 8 * 1024 * 1024:
            raise ValueError("Response exceeds 8 MiB")
        try:
            return json.loads(data) if data else None
        except (ValueError, UnicodeError) as exc:
            raise ValueError("HTTP response is not valid JSON; check service endpoint and media type") from exc

    def transport():
        url, ignore, proxy = core.rest_config()
        return url, core.rest_opener(ignore, proxy)

    def root(url, suffix):
        p = urlsplit(url)
        path = p.path.rstrip("/")
        if not path.endswith(suffix):
            raise ValueError("Unexpected configured endpoint")
        return urlunsplit((p.scheme, p.netloc, path[:-len(suffix)], p.query, ""))

    def checked_topic(topic):
        if not re.fullmatch(r"[A-Za-z0-9._-]{1,249}", topic) or topic in (".", ".."):
            raise ValueError("Invalid topic name")
        return topic

    def segment(value):
        if not value or value in (".", "..") or "/" in value or "\\" in value:
            raise ValueError("Invalid path segment")
        return value

    def parse_date(s):
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            raise ValueError("Use ISO 8601 with timezone, e.g. 2026-01-01T10:00:00Z")
        return int(dt.timestamp() * 1000)

    def field_value(value, field):
        for part in field.split("."):
            if not isinstance(value, dict) or part not in value:
                return False, None
            value = value[part]
        return True, value

    def scan(topic, limit=10, scan_offsets=1000, format="avro", predicate=None,
             partition=None, offset=None, mode="search", deadline=None):
        checked_topic(topic)
        if format not in ("avro", "json", "binary", "jsonschema", "protobuf"):
            raise ValueError("Unsupported consumer format")
        deadline = min(deadline, time.monotonic() + 85) if deadline is not None else time.monotonic() + 85
        url, opener = transport()
        meta = core.topic_offsets(url, opener, topic, deadline)
        parts = meta["partitions"]
        if partition is not None:
            parts = [p for p in parts if p["partition"] == partition]
            if not parts:
                raise ValueError("Partition does not exist")
        if offset is not None and not parts[0]["beginning_offset"] <= offset < parts[0]["end_offset"]:
            return {"status": "success", "records": [], "scanned": 0,
                    "complete": True, "note": "Requested offset is outside retained range"}
        ends = {p["partition"]: p["end_offset"] for p in parts}
        starts = {p["partition"]: max(p["beginning_offset"], p["end_offset"] - scan_offsets)
                  for p in parts}
        if offset is not None:
            starts[partition], ends[partition] = offset, offset + 1
        if all(starts[p] >= ends[p] for p in starts):
            return {"status": "success", "records": [], "scanned": 0, "complete": True,
                    "note": "Selected offset ranges are empty"}
        # Unique group and instance, manual assignment, disabled auto commit.
        group = "mcp-read-" + uuid.uuid4().hex
        instance = "reader-" + uuid.uuid4().hex
        base = root(url, "/topics")
        consumers = core.child_url(base, "consumers", group)
        expected = core.child_url(consumers, "instances", instance)
        consumer = expected
        cleanup_error = None
        created = False
        records, scanned, empty = [], 0, 0
        returned_bytes = 0
        reached = {p for p in starts if starts[p] >= ends[p]}
        reason = "offset_range_end"
        error = None
        missing_timestamp = False
        stage = "create_consumer"
        try:
            # Even if the create response is lost, attempt cleanup of this unique instance.
            created = True
            response = request(opener, consumers, "POST", {
                "name": instance, "format": format, "auto.offset.reset": "earliest",
                "auto.commit.enable": "false", "consumer.request.timeout.ms": "3000"
            }, deadline=deadline)
            if not isinstance(response, dict) or response.get("instance_id") != instance:
                raise ValueError("Unexpected consumer creation response")
            returned = response.get("base_uri")
            if not isinstance(returned, str):
                raise ValueError("Consumer response lacks base_uri")
            # Never follow an arbitrary server-supplied host. Use configured ingress
            # when the returned path matches our own generated consumer identity.
            returned_path = urlsplit(returned).path.rstrip("/")
            if not returned_path.endswith("/consumers/" + group + "/instances/" + instance):
                raise ValueError("Unexpected consumer instance path")
            if core.origin(returned) == core.origin(expected) and urlsplit(returned).path.rstrip("/") == urlsplit(expected).path.rstrip("/"):
                consumer = returned
            # REST consumers are pinned to a proxy instance. If ingress lacks
            # affinity, calls can fail; report it, do not redirect to internal hosts.
            assignment = [{"topic": topic, "partition": p} for p in starts if p not in reached]
            stage = "assign_partitions"
            request(opener, core.child_url(consumer, "assignment"), "POST",
                    {"partitions": assignment}, deadline=deadline)
            stage = "seek_offsets"
            request(opener, core.child_url(consumer, "positions"), "POST",
                    {"offsets": [dict(x, offset=starts[x["partition"]]) for x in assignment]},
                    deadline=deadline)
            stage = "read_records"
            media = "application/vnd.kafka." + format + ".v2+json"
            while len(reached) < len(starts):
                if time.monotonic() >= deadline:
                    reason = "time_limit"
                    break
                endpoint = core.child_url(consumer, "records")
                ep = urlsplit(endpoint)
                query = "&".join(filter(None, [ep.query, urlencode({"timeout": 1000, "max_bytes": 1048576})]))
                batch = request(opener, urlunsplit((ep.scheme, ep.netloc, ep.path, query, "")),
                                accept=media, deadline=deadline)
                if not isinstance(batch, list):
                    raise ValueError("Expected records array")
                empty = empty + 1 if not batch else 0
                if empty >= 2:
                    reason = "empty_polls"
                    break
                for row in batch:
                    if not isinstance(row, dict):
                        raise ValueError("Invalid record")
                    p, off = row.get("partition"), row.get("offset")
                    if row.get("topic") != topic or type(p) is not int or p not in starts or type(off) is not int:
                        raise ValueError("Unexpected record metadata")
                    if off >= ends[p]:
                        reached.add(p)
                        continue
                    if p in reached or off < starts[p]:
                        continue
                    scanned += 1
                    if off + 1 >= ends[p]:
                        reached.add(p)
                    if scanned > 10000:
                        reason = "scan_limit"
                        break
                    matched = predicate(row) if predicate else True
                    if matched is None:
                        missing_timestamp = True
                    elif matched:
                        size = len(json.dumps(row, ensure_ascii=False).encode("utf-8"))
                        if returned_bytes + size > 4 * 1024 * 1024:
                            reason = "response_size_limit"
                            break
                        returned_bytes += size
                        records.append(row)
                    if mode == "latest" and len(records) > limit:
                        # Keep newest candidates by timestamp if present, otherwise
                        # by per-partition offset (not a global Kafka order).
                        records.sort(key=record_order)
                        records = records[-limit:]
                    elif mode != "latest" and len(records) >= limit:
                        reason = "result_limit"
                        break
                if reason in ("scan_limit", "result_limit", "response_size_limit"):
                    break
            if mode == "latest":
                records.sort(key=record_order, reverse=True)
        except (ValueError, OSError, TypeError, KeyError) as exc:
            error = stage + ": " + core.describe_error(exc)
            if "40403" in error:
                error += "; consumer instance not found; check REST Proxy ingress affinity"
            if "406" in error or "415" in error or "422" in error:
                error += "; check record serialization and supported REST media types"
        finally:
            if created:
                try:
                    request(opener, consumer, "DELETE", deadline=time.monotonic() + 8)
                except (ValueError, OSError) as exc:
                    cleanup_error = core.describe_error(exc)
        complete = len(reached) == len(starts) and not error and not missing_timestamp and reason not in ("scan_limit", "response_size_limit")
        result = {"status": "error" if error and not records else
                  "partial" if error or cleanup_error or missing_timestamp or not complete else "success",
                  "topic": topic, "records": records, "scanned": scanned,
                  "complete": complete, "stop_reason": reason, "note": NOTE,
                  "offset_ranges": [{"partition": p, "start": starts[p], "end_exclusive": ends[p]} for p in starts]}
        if mode == "latest":
            result["ordering"] = ("timestamp" if records and all(type(r.get("timestamp")) is int for r in records)
                                  else "partition offsets only; no global chronological order")
        if missing_timestamp:
            result["warning"] = "Missing or invalid timestamps; date filter cannot evaluate those records"
        if error:
            result["message"] = error
        if cleanup_error:
            result["cleanup_warning"] = "Temporary consumer deletion failed: " + cleanup_error
        return result

    def record_order(row):
        ts = row.get("timestamp")
        return (ts if type(ts) is int else -1, row["partition"], row["offset"])

    def search(topic, key=MISSING, field=None, value=None, text=None, start=None, end=None, timestamp_field=None, **kw):
        lo, hi = (parse_date(start) if start else None), (parse_date(end) if end else None)
        if lo is not None and hi is not None and lo >= hi:
            raise ValueError("Start must precede end")
        def match(row):
            if key is not MISSING and ("key" not in row or row["key"] != key):
                return False
            if field is not None:
                found, actual = field_value(row.get("value"), field)
                if not found or actual != value:
                    return False
            if text is not None and text not in json.dumps(row.get("value"), ensure_ascii=False):
                return False
            if lo is not None or hi is not None:
                ts = row.get("timestamp")
                if timestamp_field is not None:
                    found, ts = field_value(row.get("value"), timestamp_field)
                    if not found:
                        return None
                if isinstance(ts, str):
                    try:
                        ts = parse_date(ts)
                    except ValueError:
                        return None
                if type(ts) is not int:
                    return None
                if lo is not None and ts < lo or hi is not None and ts >= hi:
                    return False
            return True
        return scan(topic, predicate=match, **kw)


    def search_all(mode, query, field=None, topic_prefix=None, after_topic=None,
                   limit=10, scan_offsets=1000, format="avro", max_topics=5,
                   seconds_per_topic=15):
        """One bounded page; clients can continue with the last attempted topic."""
        filters = {}
        if mode == "key":
            filters["key"] = query
        elif mode == "field":
            if not field:
                raise ValueError("field is required for field search")
            filters.update(field=field, value=query)
        elif mode == "text":
            if not isinstance(query, str) or not query:
                raise ValueError("Text query must be a non-empty JSON string")
            filters["text"] = query
        elif mode == "date":
            if not isinstance(query, dict) or set(query) - {"start", "end", "timestamp_field"} or not all(isinstance(query.get(k), str) for k in ("start", "end")):
                raise ValueError("Date query requires JSON object with start and end")
            if "timestamp_field" in query and not isinstance(query["timestamp_field"], str):
                raise ValueError("timestamp_field must be a string")
            if parse_date(query["start"]) >= parse_date(query["end"]):
                raise ValueError("Start must precede end")
            filters.update(query)
        else:
            raise ValueError("Unknown search mode")
        if field is not None and mode != "field":
            raise ValueError("field is only used in field mode")
        deadline = time.monotonic() + 85
        url, ignore, proxy = core.rest_config()
        topics = core.fetch_topics(url, ignore, proxy, deadline)
        selected = [t for t in topics if (not topic_prefix or t.startswith(topic_prefix))]
        remaining = [t for t in selected if after_topic is None or t > after_topic]
        rows = []
        matches, total_scanned, response_bytes = 0, 0, 0
        for topic in remaining[:max_topics]:
            if time.monotonic() + 9 >= deadline:
                break
            try:
                result = search(topic, limit=limit, scan_offsets=scan_offsets,
                                format=format, deadline=min(deadline-8, time.monotonic()+seconds_per_topic),
                                **filters)
            except (ValueError, OSError, TypeError, KeyError) as exc:
                result = {"status": "error", "topic": topic, "records": [], "scanned": 0,
                          "complete": False, "message": core.describe_error(exc)}
            # Bound the entire page, not just each topic. Preserve the cursor
            # and report an explicit truncation rather than silently losing hits.
            records = result.get("records", [])
            retained = []
            for row in records:
                size = len(json.dumps(row, ensure_ascii=False).encode("utf-8"))
                if response_bytes + size > 4 * 1024 * 1024:
                    result["status"] = "partial"
                    result["complete"] = False
                    result["stop_reason"] = "global_response_size_limit"
                    break
                response_bytes += size
                retained.append(row)
            result["records"] = retained
            result["match_count"] = len(retained)
            matches += len(retained)
            total_scanned += result.get("scanned", 0)
            rows.append(result)
            if result.get("stop_reason") == "global_response_size_limit":
                break
        next_cursor = rows[-1]["topic"] if rows and len(rows) < len(remaining) else None
        complete = len(rows) == len(remaining) and all(r.get("status") == "success" and r.get("complete") for r in rows)
        return {"status": "success" if complete else "partial",
                "selected_topics": len(selected), "remaining_at_start": len(remaining),
                "attempted_topics": len(rows), "match_count": matches, "scanned": total_scanned,
                "topics": rows, "next_after_topic": next_cursor, "complete": complete,
                "note": "Searches recent offset windows, not entire retained history. Each page lists current visible topics; not a cluster snapshot. " + NOTE}

    def registry():
        _, ignore, proxy = core.rest_config()
        url = os.getenv("KAFKA_SCHEMA_REGISTRY_URL", "").strip()
        if not url:
            raise ValueError("Missing KAFKA_SCHEMA_REGISTRY_URL in local .env; use the URL from devtools-kafka and recreate the container")
        core.origin(url)
        p = urlsplit(url)
        path = p.path.rstrip("/")
        if not path.endswith("/subjects"):
            path += "/subjects"
        return urlunsplit((p.scheme, p.netloc, path, p.query, "")), core.rest_opener(ignore, proxy)

    def schema_list():
        url, op = registry()
        data = request(op, url, accept=REGISTRY)
        if not isinstance(data, list) or not all(isinstance(s, str) for s in data):
            raise ValueError("Unexpected subjects response")
        return {"status": "success", "subjects": data}

    def versions(subject):
        url, op = registry()
        data = request(op, core.child_url(url, segment(subject), "versions"), accept=REGISTRY)
        if not isinstance(data, list):
            raise ValueError("Unexpected versions response")
        return {"status": "success", "subject": subject, "versions": data}

    def schema(subject, version="latest"):
        url, op = registry()
        data = request(op, core.child_url(url, segment(subject), "versions", segment(version)), accept=REGISTRY)
        if not isinstance(data, dict) or not isinstance(data.get("schema"), str):
            raise ValueError("Unexpected schema response")
        return data

    def compare(subject, version_a, version_b):
        a, b = schema(subject, version_a), schema(subject, version_b)
        av, bv = json.loads(a["schema"]), json.loads(b["schema"])
        def fields(s):
            return {f["name"]: f for f in s.get("fields", [])} if isinstance(s, dict) else {}
        af, bf = fields(av), fields(bv)
        return {"status": "success", "subject": subject, "identical": av == bv,
                "added_fields": sorted(bf.keys() - af.keys()), "removed_fields": sorted(af.keys() - bf.keys()),
                "changed_fields": sorted(k for k in af.keys() & bf.keys() if af[k] != bf[k]),
                "schema_a": a, "schema_b": b, "note": "Structural comparison, not a compatibility guarantee"}

    def avro_schema(subject):
        result = schema(subject)
        if result.get("schemaType", "AVRO") != "AVRO" or result.get("references"):
            raise ValueError("Only self-contained Avro schemas are supported by local helper")
        return json.loads(result["schema"]), result["schema"]

    def branch_name(s):
        if isinstance(s, str):
            return s
        t = s["type"]
        if t in ("record", "enum", "fixed"):
            n = s["name"]
            return n if "." in n or not s.get("namespace") else s["namespace"] + "." + n
        return t

    def avro(s, value=None, generate=False, depth=0):
        """Conservative subset of Avro JSON encoding; reject unresolved types."""
        if depth > 30:
            raise ValueError("Schema nesting too deep or recursive")
        if isinstance(s, list):
            if generate:
                if "null" in s:
                    return None
                branch = s[0]
                return {branch_name(branch): avro(branch, generate=True, depth=depth+1)}
            if value is None and "null" in s:
                return value
            if isinstance(value, dict) and len(value) == 1:
                k, v = next(iter(value.items()))
                for branch in s:
                    if branch_name(branch) == k and k != "null":
                        avro(branch, v, depth=depth+1)
                        return value
            raise ValueError("Avro union requires null or a branch-name wrapper")
        obj = s if isinstance(s, dict) else {}
        t = obj.get("type", s)
        if isinstance(t, (dict, list)):
            return avro(t, value, generate, depth+1)
        if obj.get("logicalType"):
            raise ValueError("Logical types require a full Avro implementation")
        if t == "record":
            fields = obj["fields"]
            if generate:
                return {f["name"]: avro(f["type"], generate=True, depth=depth+1) for f in fields}
            if not isinstance(value, dict) or set(value) != {f["name"] for f in fields}:
                raise ValueError("Record fields must match schema")
            for f in fields:
                avro(f["type"], value[f["name"]], depth=depth+1)
        elif t == "array":
            if generate: return []
            if not isinstance(value, list): raise ValueError("Expected array")
            for v in value: avro(obj["items"], v, depth=depth+1)
        elif t == "map":
            if generate: return {}
            if not isinstance(value, dict): raise ValueError("Expected map")
            for v in value.values(): avro(obj["values"], v, depth=depth+1)
        elif t == "enum":
            if generate: return obj["symbols"][0]
            if value not in obj["symbols"]: raise ValueError("Invalid enum symbol")
        elif t in ("null", "boolean", "int", "long", "float", "double", "string"):
            defaults = {"null": None, "boolean": False, "int": 0, "long": 0, "float": 0.0, "double": 0.0, "string": "test"}
            if generate: return defaults[t]
            valid = {"null": value is None, "boolean": type(value) is bool,
                     "int": type(value) is int and -(2**31) <= value < 2**31,
                     "long": type(value) is int and -(2**63) <= value < 2**63,
                     "float": type(value) in (int, float), "double": type(value) in (int, float),
                     "string": isinstance(value, str)}[t]
            if not valid: raise ValueError("Invalid Avro " + t)
        else:
            raise ValueError("Unsupported Avro type: " + str(t))
        return value

    def dummy(topic):
        checked_topic(topic)
        k, _ = avro_schema(topic + "-key")
        v, _ = avro_schema(topic + "-value")
        key, value = avro(k, generate=True), avro(v, generate=True)
        avro(k, key)
        avro(v, value)
        return {"status": "success", "topic": topic, "key": key,
                "value": value, "note": "Basic Avro JSON subset; synthetic values"}

    def validate(topic, key, value):
        checked_topic(topic)
        k, _ = avro_schema(topic + "-key")
        v, _ = avro_schema(topic + "-value")
        avro(k, key)
        avro(v, value)
        return {"status": "success", "valid": True, "note": "Validated supported Avro JSON subset only"}

    def publish(topic, key, value, confirmation):
        checked_topic(topic)
        allowed = {t.strip() for t in os.getenv("KAFKA_WRITE_TOPICS", "").split(",") if t.strip()}
        if os.getenv("KAFKA_ENABLE_WRITE", "false").lower() != "true" or topic not in allowed:
            raise ValueError("Publishing disabled or topic not explicitly allowlisted")
        if confirmation != "PUBLICAR " + topic:
            raise ValueError("Explicit confirmation required: PUBLICAR " + topic)
        k, ks = avro_schema(topic + "-key")
        v, vs = avro_schema(topic + "-value")
        avro(k, key)
        avro(v, value)
        url, op = transport()
        try:
            data = request(op, core.child_url(url, topic), "POST",
                           {"key_schema": ks, "value_schema": vs, "records": [{"key": key, "value": value}]},
                           content_type=AVRO)
        except (ValueError, OSError) as exc:
            return {"status": "error", "message": "Publication not confirmed; inspect broker before retrying: " + core.describe_error(exc)}
        offsets = data.get("offsets") if isinstance(data, dict) else None
        if not isinstance(offsets, list) or len(offsets) != 1 or not isinstance(offsets[0], dict) or offsets[0].get("error_code") not in (0, None) or type(offsets[0].get("offset")) is not int or offsets[0]["offset"] < 0:
            return {"status": "error", "message": "Publication not confirmed; inspect broker before retrying",
                    "response": data}
        return {"status": "success", "topic": topic, "response": data}

    def admin(*segments):
        base = os.getenv("KAFKA_ADMIN_CLUSTER_URL", "").strip()
        if not base:
            raise ValueError("Missing KAFKA_ADMIN_CLUSTER_URL in local .env; REST v3 requires a real cluster resource URL")
        core.origin(base)
        _, ignore, proxy = core.rest_config()
        op = core.rest_opener(ignore, proxy)
        current = core.child_url(base, *segments)
        seen, rows = set(), []
        deadline = time.monotonic() + 85
        while current:
            if current in seen or len(seen) >= 100 or core.origin(current) != core.origin(base):
                raise ValueError("Invalid admin pagination")
            seen.add(current)
            data = request(op, current, accept="application/json", deadline=deadline)
            if not isinstance(data, dict) or not isinstance(data.get("data"), list):
                raise ValueError("Expected REST v3 data array")
            rows.extend(data["data"])
            next_page = (data.get("metadata") or {}).get("next")
            current = urljoin(current, next_page) if next_page else None
        return {"status": "success", "data": rows}

    def rate(topic, seconds=5):
        deadline = time.monotonic() + 85
        url, op = transport()
        a = core.topic_offsets(url, op, checked_topic(topic), deadline)
        start = time.monotonic()
        if start + seconds >= deadline:
            raise TimeoutError("Insufficient sampling time remaining")
        time.sleep(seconds)
        b = core.topic_offsets(url, op, topic, deadline)
        elapsed = time.monotonic() - start
        old = {p["partition"]: p["end_offset"] for p in a["partitions"]}
        new = {p["partition"]: p["end_offset"] for p in b["partitions"]}
        if old.keys() != new.keys() or any(new[p] < old[p] for p in old):
            raise ValueError("Partition layout or offsets changed; rate unavailable")
        delta = sum(new[p] - old[p] for p in old)
        return {"status": "success", "topic": topic, "new_offsets": delta,
                "elapsed_seconds": elapsed, "offsets_per_second": delta / elapsed,
                "note": "Approximate offset growth, not exact records per second"}

    def export(topic, output_format="json", **kw):
        result = scan(topic, mode="latest", **kw)
        if result["status"] == "error": return result
        rows = result.pop("records")
        if output_format == "csv":
            out = io.StringIO()
            w = csv.writer(out)
            w.writerow(["topic", "partition", "offset", "timestamp", "key", "value"])
            for r in rows:
                cells = [r.get(k) for k in ("topic", "partition", "offset", "timestamp", "key", "value")]
                # JSON encoding avoids formula interpretation of arbitrary key/value.
                cells[4:] = [json.dumps(v, ensure_ascii=False) for v in cells[4:]]
                w.writerow(["'" + x if isinstance(x, str) and x.lstrip().startswith(("=", "+", "-", "@")) else x for x in cells])
            result["export"] = out.getvalue()
        else:
            result["export"] = json.dumps(rows, ensure_ascii=False, indent=2)
        result["format"] = output_format
        result["record_count"] = len(rows)
        return result


    def diagnose(topic=None):
        """Read-only endpoint probes; no consumers or records are created/read."""
        from urllib.error import HTTPError, URLError
        checks = []
        def check(name, method, fn):
            try:
                value = fn()
                row = {"check": name, "method": method, "status": "success"}
                if value is not None:
                    row["detail"] = value
            except (ValueError, OSError, TypeError, KeyError) as exc:
                row = {"check": name, "method": method, "status": "error",
                       "message": core.describe_error(exc)}
            checks.append(row)
            return row["status"] == "success"
        url, ignore, proxy = core.rest_config()
        op = core.rest_opener(ignore, proxy)
        deadline = time.monotonic() + 85
        topics = []
        def list_probe():
            topics.extend(core.fetch_topics(url, ignore, proxy, deadline))
            return {"visible_topics": len(topics)}
        if check("Kafka REST v2 topics", "GET /topics", list_probe):
            if topic is None:
                topic = next((t for t in topics if not t.startswith("_")), None)
            if topic:
                checked_topic(topic)
                endpoint = core.child_url(url, topic, "partitions")
                partitions = []
                def partitions_probe():
                    data = core.get_json(op, endpoint, deadline)
                    if not isinstance(data, list) or not data:
                        raise ValueError("Expected non-empty v2 partition list")
                    partitions.extend(p["partition"] for p in data
                                      if isinstance(p, dict) and type(p.get("partition")) is int and p["partition"] >= 0)
                    if not partitions:
                        raise ValueError("No valid partition IDs")
                    return {"partition_count": len(partitions)}
                if check("Kafka partitions", "GET /topics/{topic}/partitions", partitions_probe):
                    def offsets_probe():
                        data = core.get_json(op, core.child_url(endpoint, partitions[0], "offsets"), deadline)
                        if not isinstance(data, dict):
                            raise ValueError("Expected offsets object")
                        b, e = data.get("beginning_offset"), data.get("end_offset")
                        if type(b) is not int or type(e) is not int or not 0 <= b <= e:
                            raise ValueError("Invalid beginning_offset/end_offset")
                        return {"partition": partitions[0], "offset_range_available": True}
                    check("Kafka offsets", "GET /topics/{topic}/partitions/{partition}/offsets", offsets_probe)
            else:
                checks.append({"check": "Kafka partitions and offsets", "status": "not_tested",
                               "message": "No non-internal topic selected"})
        if os.getenv("KAFKA_SCHEMA_REGISTRY_URL", "").strip():
            def registry_probe():
                rurl, rop = registry()
                data = request(rop, rurl, accept=REGISTRY, deadline=deadline)
                if not isinstance(data, list) or not all(isinstance(x, str) for x in data):
                    raise ValueError("Expected subject name array")
                return {"subject_count": len(data)}
            check("Schema Registry", "GET /subjects", registry_probe)
        else:
            checks.append({"check": "Schema Registry", "status": "not_configured",
                           "message": "Set KAFKA_SCHEMA_REGISTRY_URL in local .env and recreate Docker"})
        if os.getenv("KAFKA_ADMIN_CLUSTER_URL", "").strip():
            def admin_probe():
                base = os.getenv("KAFKA_ADMIN_CLUSTER_URL").strip()
                core.origin(base)
                data = request(op, core.child_url(base, "consumer-groups"),
                               accept="application/json", deadline=deadline)
                if not isinstance(data, dict) or not isinstance(data.get("data"), list):
                    raise ValueError("Expected REST v3 data array")
                return {"first_page_groups": len(data["data"])}
            check("REST v3 administration", "GET /consumer-groups", admin_probe)
        else:
            def discover_probe():
                base = root(url, "/topics")
                data = request(op, core.child_url(base, "kafka", "v3", "clusters"),
                               accept="application/json", deadline=deadline)
                if not isinstance(data, dict) or not isinstance(data.get("data"), list):
                    raise ValueError("Expected REST v3 cluster list")
                ids = [r["cluster_id"] for r in data["data"] if isinstance(r, dict) and isinstance(r.get("cluster_id"), str)]
                return {"cluster_ids": ids, "note": "Set KAFKA_ADMIN_CLUSTER_URL to authorized cluster resource; no auto-selection"}
            check("REST v3 discovery (optional)", "GET /kafka/v3/clusters", discover_probe)
            checks.append({"check": "REST v3 administration", "status": "not_configured",
                           "message": "KAFKA_ADMIN_CLUSTER_URL not configured"})
        checks.append({"check": "Consumer create / assign / seek / read", "status": "not_tested",
                       "message": "No consumer created by diagnostics; use latest messages on a known topic to test these steps"})
        checks.append({"check": "Avro publication", "status": "not_tested",
                       "message": "Publication never tested by diagnostics"})
        return {"status": "partial" if any(r["status"] != "success" for r in checks) else "success",
                "selected_topic": topic, "ssl_verification": not ignore, "proxy_mode": proxy,
                "data": checks, "note": "Only GET probes. No credentials, full URLs or records returned."}

    string = {"type": "string", "minLength": 1}
    integer = lambda low, high: {"type": "integer", "minimum": low, "maximum": high}
    enum = lambda *values: {"type": "string", "enum": list(values)}
    topic = {"topic": string}
    scan_props = dict(topic, limit=integer(1, 100), scan_offsets=integer(1, 10000),
                      format=enum("avro", "json", "binary", "jsonschema", "protobuf"))
    add("kafka_diagnose_endpoints", "Test REST v2 partitions and offsets, Schema Registry and REST v3 without creating consumers or publishing.", topic, [], diagnose)
    add("kafka_get_latest_messages", "Read bounded recent offset ranges, using isolated temporary consumers.", scan_props, ["topic"], lambda **kw: scan(mode="latest", **kw))
    add("kafka_search_by_key", "Find exact keys in bounded recent offsets.", dict(scan_props, key={}), ["topic", "key"], search)
    add("kafka_search_by_field", "Find exact dotted JSON value.", dict(scan_props, field=string, value={}), ["topic", "field", "value"], search)
    add("kafka_search_by_text", "Find text in JSON values.", dict(scan_props, text=string), ["topic", "text"], search)
    add("kafka_search_by_date", "Filter records with ISO timestamps when provided by REST Proxy.", dict(scan_props, start=string, end=string, timestamp_field=string), ["topic", "start", "end"], search)
    add("kafka_search_all_topics", "Search visible topics by exact key, JSON field, text or date; bounded page with continuation cursor.",
        {"mode": enum("key", "field", "text", "date"), "query": {}, "field": string,
         "topic_prefix": string, "after_topic": string, "limit": scan_props["limit"],
         "scan_offsets": scan_props["scan_offsets"], "format": scan_props["format"],
         "max_topics": integer(1, 20), "seconds_per_topic": integer(5, 60)}, ["mode", "query"], search_all)
    add("kafka_get_message", "Read one partition offset.", dict(topic, partition=integer(0, 2147483647), offset=integer(0, 2**63-1), format=scan_props["format"]), ["topic", "partition", "offset"], lambda **kw: scan(limit=1, **kw))
    add("kafka_list_schemas", "List registry subjects.", {}, [], schema_list)
    add("kafka_get_schema", "Get subject schema version.", {"subject": string, "version": string}, ["subject"], lambda **kw: {"status": "success", **schema(**kw)})
    add("kafka_schema_versions", "List registry subject versions.", {"subject": string}, ["subject"], versions)
    add("kafka_compare_schemas", "Compare two schema versions structurally.", {"subject": string, "version_a": string, "version_b": string}, ["subject", "version_a", "version_b"], compare)
    add("kafka_get_topic_config", "List topic configuration via REST v3 cluster URL.", topic, ["topic"], lambda topic: admin("topics", checked_topic(topic), "configs"))
    add("kafka_list_consumer_groups", "List consumer groups via REST v3.", {}, [], lambda: admin("consumer-groups"))
    add("kafka_get_consumer_lag", "List consumer group lag via REST v3.", {"group": string}, ["group"], lambda group: admin("consumer-groups", segment(group), "lags"))
    add("kafka_get_message_rate", "Sample offset growth over seconds.", dict(topic, seconds=integer(1, 30)), ["topic"], rate)
    add("kafka_monitor", "Summarize estimated topic counts and partitions.", {}, [], core.count_all_topics)
    add("kafka_export_messages", "Return bounded recent records in JSON or CSV for local export.", dict(scan_props, output_format=enum("json", "csv")), ["topic"], export)
    add("kafka_generate_dummy", "Generate synthetic Avro key/value for supported schema subset.", topic, ["topic"], dummy)
    add("kafka_validate_avro", "Validate supported Avro JSON subset against current schemas.", dict(topic, key={}, value={}), ["topic", "key", "value"], validate)
    add("kafka_send_avro_message", "Publish one Avro record only with opt-in, allowlist and explicit confirmation.", dict(topic, key={}, value={}, confirmation=string), ["topic", "key", "value", "confirmation"], publish, write=True)
    return tools, handlers
