"""Bounded, read-only Kafka searches without consumer group commits."""
import json
import time
from typing import Optional

from kafka import KafkaConsumer, TopicPartition


def _text(data):
    return None if data is None else data.decode("utf-8", errors="replace")


def _field_matches(data, field, expected):
    try:
        value = json.loads(data)
        for part in field.split("."):
            value = value[part]
    except (ValueError, KeyError, TypeError):
        return False
    if isinstance(value, str):
        return value == expected
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")) == expected


def _record(record):
    value = _text(record.value)
    key = _text(record.key)
    truncated = value is not None and len(value) > 4000
    if truncated:
        value = value[:4000]
    elif value is not None:
        try:
            value = json.loads(value)
        except (ValueError, RecursionError):
            pass
    return {
        "topic": record.topic, "partition": record.partition,
        "offset": record.offset, "timestamp_ms": record.timestamp,
        "key": key[:1000] if key is not None else None,
        "value": value, "value_truncated": truncated,
        "headers": [
            [name, (_text(data) or "")[:1000] if data is not None else None]
            for name, data in record.headers[:20]
        ],
    }


def search_messages(
    config: dict, topic: str, key: Optional[str] = None,
    text: Optional[str] = None, field: Optional[str] = None,
    value: Optional[str] = None, header: Optional[str] = None,
    header_value: Optional[str] = None, lookback_minutes: int = 60,
    max_messages: int = 10000, limit: int = 10,
    partition: Optional[int] = None, offset: Optional[int] = None,
):
    """Scan retained records, or read exactly one partition/offset."""
    if not topic or topic.startswith("__"):
        raise ValueError("A non-internal topic is required")
    if not 1 <= lookback_minutes <= 10080:
        raise ValueError("lookback_minutes must be 1..10080")
    if not 1 <= max_messages <= 100000 or not 1 <= limit <= 20:
        raise ValueError("max_messages must be 1..100000 and limit 1..20")
    if (field is None) != (value is None) or (header is None) != (header_value is None):
        raise ValueError("Provide both field/value or header/header_value")
    if offset is not None and (partition is None or offset < 0):
        raise ValueError("An offset requires a partition and must be non-negative")
    # Keep common Kafka connection settings; this consumer owns its read options.
    settings = {k: v for k, v in config.items()
                if k not in ("bootstrap.servers", "client.id")
                and (k.startswith("ssl_") or k.startswith("sasl_")
                     or k == "security_protocol")}
    consumer = KafkaConsumer(
        bootstrap_servers=config.get("bootstrap.servers", "localhost:9092"),
        client_id=config.get("client.id", "kafka-mcp") + "-search",
        group_id=None, enable_auto_commit=False,
        allow_auto_create_topics=False, auto_offset_reset="none",
        request_timeout_ms=15000, session_timeout_ms=6000,
        heartbeat_interval_ms=2000, api_version_auto_timeout_ms=5000,
        **settings,
    )
    try:
        ids = consumer.partitions_for_topic(topic)
        if not ids or (partition is not None and partition not in ids):
            raise ValueError("Topic or partition not found")
        partitions = [TopicPartition(topic, p) for p in sorted(ids)
                      if partition is None or p == partition]
        if len(partitions) > 200:
            raise ValueError("Specify a partition for topics with more than 200 partitions")
        beginnings = consumer.beginning_offsets(partitions)
        ends = consumer.end_offsets(partitions)
        cutoff = int(time.time() * 1000) - lookback_minutes * 60000
        if offset is not None:
            tp = partitions[0]
            starts = {tp: offset}
            ends[tp] = min(ends[tp], offset + 1)
            if offset < beginnings[tp]:
                raise ValueError("Offset is no longer retained")
        else:
            timed = consumer.offsets_for_times({p: cutoff for p in partitions})
            starts = {p: max(beginnings[p], timed[p].offset) if timed.get(p)
                      else ends[p] for p in partitions}
        active = {p for p in partitions if starts[p] < ends[p]}
        consumer.assign(sorted(active, key=lambda p: p.partition))
        for p in active:
            consumer.seek(p, starts[p])

        matches = []
        scanned = 0
        deadline = time.monotonic() + 15
        stop = "snapshot_complete"
        while active:
            if time.monotonic() >= deadline:
                stop = "timeout"
                break
            if scanned >= max_messages:
                stop = "scan_limit"
                break
            if len(matches) >= limit:
                stop = "result_limit"
                break
            batches = consumer.poll(timeout_ms=500,
                                    max_records=min(500, max_messages - scanned))
            for p, records in batches.items():
                if p not in active:
                    continue
                for record in records:
                    if record.offset >= ends[p]:
                        break
                    scanned += 1
                    raw = _text(record.value)
                    if ((offset is None or record.offset == offset)
                        and (offset is not None or record.timestamp >= cutoff)
                        and (key is None or _text(record.key) == key)
                        and (text is None or (raw is not None and text in raw))
                        and (field is None or (raw is not None and _field_matches(raw, field, value)))
                        and (header is None or any(n == header and _text(v) == header_value
                                                   for n, v in record.headers))):
                        matches.append(_record(record))
                    if len(matches) >= limit or scanned >= max_messages:
                        break
                if len(matches) >= limit or scanned >= max_messages:
                    break
            # Poll may advance beyond records inspected if a bound was reached.
            # Do not advertise complete coverage in that case.
            if len(matches) >= limit:
                stop = "result_limit"
                break
            if scanned >= max_messages:
                stop = "scan_limit"
                break
            for p in list(active):
                if consumer.position(p) >= ends[p]:
                    consumer.pause(p)
                    active.remove(p)
        return {"topic": topic, "matches": matches, "scanned": scanned,
                "complete": stop == "snapshot_complete", "stop_reason": stop}
    finally:
        consumer.close(autocommit=False)
