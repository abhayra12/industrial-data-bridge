"""
MQTT source for dlt pipelines.

This source consumes messages from MQTT topics and yields records
suitable for loading into data warehouses.

Features:
- Sparkplug B payload decoding
- JSON payload support
- Incremental loading
- Topic metadata extraction
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any, Iterator

import dlt
from dlt.sources import DltResource
import structlog

logger = structlog.get_logger(__name__)


@dlt.source(name="mqtt")
def mqtt_source(
    messages: list[dict[str, Any]] | None = None,
    decode_sparkplug: bool = True,
) -> DltResource:
    """
    Create a dlt source from MQTT messages.
    
    This source can process raw MQTT messages or Sparkplug B
    encoded payloads.
    
    Args:
        messages: List of MQTT message dictionaries.
        decode_sparkplug: Whether to decode Sparkplug B payloads.
        
    Returns:
        dlt resource for the messages.
    """
    
    @dlt.resource(
        name="mqtt_messages",
        write_disposition="append",
        primary_key="message_id",
    )
    def mqtt_messages_resource() -> Iterator[dict[str, Any]]:
        """Generate records from MQTT messages."""
        if messages is None:
            return
        
        for msg in messages:
            topic = msg.get("topic", "")
            payload = msg.get("payload", b"")
            
            # Try to decode payload
            decoded_payload = _decode_payload(payload, decode_sparkplug)
            
            record = {
                "message_id": msg.get("id", str(datetime.utcnow().timestamp())),
                "topic": topic,
                "qos": msg.get("qos", 0),
                "retain": msg.get("retain", False),
                "timestamp": msg.get("timestamp", datetime.utcnow()),
                "payload_raw": payload.hex() if isinstance(payload, bytes) else str(payload),
                "payload_decoded": decoded_payload,
            }
            
            # Extract topic parts if Sparkplug B format
            topic_parts = _parse_sparkplug_topic(topic)
            if topic_parts:
                record.update(topic_parts)
            
            yield record
    
    @dlt.resource(
        name="sparkplug_metrics",
        write_disposition="append",
        primary_key=["message_id", "metric_name"],
    )
    def sparkplug_metrics_resource() -> Iterator[dict[str, Any]]:
        """
        Extract individual metrics from Sparkplug B payloads.
        
        Creates a separate record for each metric in the payload.
        """
        if messages is None:
            return
        
        for msg in messages:
            topic = msg.get("topic", "")
            payload = msg.get("payload", b"")
            msg_id = msg.get("id", str(datetime.utcnow().timestamp()))
            
            # Decode Sparkplug B payload
            decoded = _decode_sparkplug_payload(payload)
            if not decoded:
                continue
            
            # Extract topic parts
            topic_parts = _parse_sparkplug_topic(topic) or {}
            
            # Extract metrics
            metrics = decoded.get("metrics", [])
            msg_timestamp = decoded.get("timestamp")
            
            for metric in metrics:
                record = {
                    "message_id": msg_id,
                    "metric_name": metric.get("name", "unknown"),
                    "metric_value": _serialize_value(metric.get("value")),
                    "metric_type": metric.get("dataType", "Unknown"),
                    "metric_timestamp": _parse_timestamp(metric.get("timestamp")),
                    "message_timestamp": _parse_timestamp(msg_timestamp),
                    "quality": metric.get("quality", "good"),
                    **topic_parts,
                }
                yield record
    
    return mqtt_messages_resource, sparkplug_metrics_resource


def _decode_payload(payload: bytes | str, decode_sparkplug: bool) -> Any:
    """Decode MQTT payload."""
    if isinstance(payload, str):
        try:
            return json.loads(payload)
        except json.JSONDecodeError:
            return payload
    
    if isinstance(payload, bytes):
        try:
            text = payload.decode("utf-8")
            return json.loads(text)
        except (UnicodeDecodeError, json.JSONDecodeError):
            return payload.hex()
    
    return str(payload)


def _decode_sparkplug_payload(payload: bytes | str) -> dict[str, Any] | None:
    """Decode Sparkplug B JSON payload."""
    try:
        if isinstance(payload, bytes):
            payload = payload.decode("utf-8")
        return json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None


def _parse_sparkplug_topic(topic: str) -> dict[str, str] | None:
    """
    Parse Sparkplug B topic structure.
    
    Format: spBv1.0/{group_id}/{message_type}/{edge_node_id}[/{device_id}]
    """
    parts = topic.split("/")
    
    if len(parts) < 4 or not parts[0].startswith("spB"):
        return None
    
    result = {
        "sparkplug_namespace": parts[0],
        "group_id": parts[1],
        "message_type": parts[2],
        "edge_node_id": parts[3],
    }
    
    if len(parts) > 4:
        result["device_id"] = parts[4]
    
    return result


def _serialize_value(value: Any) -> Any:
    """Serialize a value for storage."""
    if value is None:
        return None
    if isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, (list, dict)):
        return json.dumps(value)
    return str(value)


def _parse_timestamp(ts: Any) -> datetime | None:
    """Parse timestamp from various formats."""
    if ts is None:
        return None
    if isinstance(ts, datetime):
        return ts
    if isinstance(ts, (int, float)):
        # Assume milliseconds if > 10^12
        if ts > 1e12:
            ts = ts / 1000
        return datetime.fromtimestamp(ts)
    if isinstance(ts, str):
        try:
            return datetime.fromisoformat(ts)
        except ValueError:
            return None
    return None
