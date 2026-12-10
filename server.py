#!/usr/bin/env python3
"""
Kafka MCP Server - A Model Context Protocol server for Kafka operations using FastMCP
"""

import json
import logging
import os
from pathlib import Path
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, Dict, Optional

from mcp.server.fastmcp import Context, FastMCP

from kafka_utils import (
    KAFKA_BEST_PRACTICES,
    KAFKA_PERFORMANCE_TUNING,
    KAFKA_TROUBLESHOOTING_GUIDE,
    KafkaManager,
)

from kafka_search import search_messages

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("kafka-mcp-server")


@dataclass
class KafkaContext:
    """Application context holding Kafka manager"""

    kafka_manager: Optional[KafkaManager] = None


# Create the FastMCP server with lifespan management
@asynccontextmanager
async def kafka_lifespan(server: FastMCP) -> AsyncIterator[KafkaContext]:
    """Manage Kafka connections lifecycle"""
    config_file = os.environ.get("KAFKA_CONFIG_FILE")
    context = KafkaContext(KafkaManager(config_file) if config_file else None)
    try:
        yield context
    finally:
        if context.kafka_manager:
            context.kafka_manager.close()


# Initialize the MCP server
mcp = FastMCP(
    "Kafka MCP Server", lifespan=kafka_lifespan,
    host=os.environ.get("MCP_HOST", "127.0.0.1"),
    port=int(os.environ.get("MCP_PORT", "8888")),
)


@mcp.tool()
def kafka_initialize_connection(config_file: str, ctx: Context) -> str:
    """Connect to Kafka using a properties file"""
    try:
        fixed_config = os.environ.get("KAFKA_CONFIG_FILE")
        if fixed_config and Path(config_file).resolve() != Path(fixed_config).resolve():
            return "Error: this deployment uses a fixed Kafka configuration."
        kafka_manager = KafkaManager(config_file)
        kafka_manager.list_topics()  # Validate the connection before replacing it.
        context = ctx.request_context.lifespan_context
        if context.kafka_manager:
            context.kafka_manager.close()
        context.kafka_manager = kafka_manager
        return f"Successfully connected to Kafka using config file: {config_file}"
    except Exception as e:
        return f"Failed to connect to Kafka: {str(e)}"


@mcp.tool()
def kafka_list_topics(ctx: Context) -> str:
    """List all topics in the Kafka cluster"""
    kafka_manager = ctx.request_context.lifespan_context.kafka_manager
    if not kafka_manager:
        return "Error: Not connected to Kafka. Please use kafka_initialize_connection first."

    try:
        topics = kafka_manager.list_topics()
        if topics:
            topics_info = []
            for topic in topics:
                topics_info.append(
                    f"• {topic['name']} (partitions: {topic['partitions']}, replication: {topic['replication_factor']})"
                )
            return f"Topics in Kafka cluster:\n" + "\n".join(topics_info)
        else:
            return "No topics found in the Kafka cluster."
    except Exception as e:
        return f"Error listing topics: {str(e)}"


@mcp.tool()
def kafka_create_topic(
    name: str,
    partitions: int = 1,
    replication_factor: int = 1,
    config: Optional[Dict[str, str]] = None,
    ctx: Context = None,
) -> str:
    """Create a new Kafka topic"""
    kafka_manager = ctx.request_context.lifespan_context.kafka_manager
    if not kafka_manager:
        return "Error: Not connected to Kafka. Please use kafka_initialize_connection first."

    try:
        result = kafka_manager.create_topic(
            name, partitions, replication_factor, config
        )
        return json.dumps(result, indent=2)
    except Exception as e:
        return f"Error creating topic: {str(e)}"


@mcp.tool()
def kafka_delete_topic(name: str, ctx: Context) -> str:
    """Delete a Kafka topic"""
    kafka_manager = ctx.request_context.lifespan_context.kafka_manager
    if not kafka_manager:
        return "Error: Not connected to Kafka. Please use kafka_initialize_connection first."

    try:
        result = kafka_manager.delete_topic(name)
        return json.dumps(result, indent=2)
    except Exception as e:
        return f"Error deleting topic: {str(e)}"


@mcp.tool()
def kafka_get_topic_info(name: str, ctx: Context) -> str:
    """Get detailed information about a specific topic"""
    kafka_manager = ctx.request_context.lifespan_context.kafka_manager
    if not kafka_manager:
        return "Error: Not connected to Kafka. Please use kafka_initialize_connection first."

    try:
        result = kafka_manager.get_topic_info(name)
        return json.dumps(result, indent=2)
    except Exception as e:
        return f"Error getting topic info: {str(e)}"


@mcp.tool()
def kafka_send_message(
    topic: str,
    message: Optional[Any] = None,
    key: Optional[str] = None,
    ctx: Context = None,
) -> str:
    """Send a message to a Kafka topic"""
    if message is None:
        return "Error: 'message' must be provided."

    kafka_manager = ctx.request_context.lifespan_context.kafka_manager
    if not kafka_manager:
        return "Error: Not connected to Kafka. Please use kafka_initialize_connection first."

    try:
        result = kafka_manager.send_message(topic, message, key)
        return json.dumps(result, indent=2)
    except Exception as e:
        return f"Error sending message: {str(e)}"


@mcp.tool()
def kafka_search_messages(
    topic: str,
    ctx: Context,
    key: Optional[str] = None,
    text: Optional[str] = None,
    field: Optional[str] = None,
    value: Optional[str] = None,
    header: Optional[str] = None,
    header_value: Optional[str] = None,
    lookback_minutes: int = 60,
    max_messages: int = 10000,
    limit: int = 10,
    partition: Optional[int] = None,
    offset: Optional[int] = None,
) -> str:
    """Search retained Kafka records by key, text, dotted JSON field, header,
    or exact partition/offset. Filters combine with AND. Without filters,
    read records from the time window (not necessarily newest first).
    No consumer group offsets are committed. A partial scan is reported.
    """
    manager = ctx.request_context.lifespan_context.kafka_manager
    if not manager:
        return "Error: Not connected to Kafka."
    try:
        result = search_messages(
            manager.config, topic, key, text, field, value, header,
            header_value, lookback_minutes, max_messages, limit, partition, offset,
        )
        return json.dumps(result, ensure_ascii=False)
    except Exception as e:
        return json.dumps({"status": "error", "message": str(e)})


@mcp.resource("kafka://topics")
def get_all_topics() -> str:
    """Provide all Kafka topics as a resource"""
    ctx = mcp.get_context()
    kafka_manager = ctx.request_context.lifespan_context.kafka_manager
    if not kafka_manager:
        return "Not connected to Kafka cluster"

    try:
        topics = kafka_manager.list_topics()
        return json.dumps(topics, indent=2)
    except Exception as e:
        return f"Error fetching topics: {str(e)}"


@mcp.resource("kafka://topic/{topic_name}")
def get_topic_resource(topic_name: str) -> str:
    """Provide specific topic information as a resource"""
    ctx = mcp.get_context()
    kafka_manager = ctx.request_context.lifespan_context.kafka_manager
    if not kafka_manager:
        return "Not connected to Kafka cluster"

    try:
        result = kafka_manager.get_topic_info(topic_name)
        return json.dumps(result, indent=2)
    except Exception as e:
        return f"Error fetching topic info: {str(e)}"


# Prompts
@mcp.prompt()
def kafka_troubleshoot(issue: str) -> str:
    """Get comprehensive troubleshooting guidance for Kafka issues"""
    return KAFKA_TROUBLESHOOTING_GUIDE.format(issue=issue)


@mcp.prompt()
def kafka_best_practices() -> str:
    """Provide Kafka best practices guidance"""
    return KAFKA_BEST_PRACTICES


@mcp.prompt()
def kafka_performance_tuning() -> str:
    """Provide Kafka performance tuning recommendations"""
    return KAFKA_PERFORMANCE_TUNING


if __name__ == "__main__":
    # Run the server
    mcp.run(transport=os.environ.get("MCP_TRANSPORT", "stdio"))
