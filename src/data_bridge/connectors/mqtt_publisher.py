"""
MQTT Publisher with Sparkplug B support.

Publishes industrial data to an MQTT broker using the Sparkplug B
specification for industrial IoT. Supports TLS and mTLS for secure
connections.

Features:
- Sparkplug B birth/death certificates
- TLS/mTLS encryption
- QoS levels 0, 1, 2
- Automatic reconnection
- Batch publishing
"""

from __future__ import annotations

import asyncio
import json
import struct
import time
from datetime import datetime
from typing import Any

import paho.mqtt.client as mqtt
import structlog

from data_bridge.core.config import MQTTConfig
from data_bridge.core.exceptions import MQTTConnectionError
from data_bridge.core.interfaces import DataPoint, Publisher

logger = structlog.get_logger(__name__)


# Sparkplug B message types
SPARKPLUG_NAMESPACE = "spBv1.0"
MSG_TYPE_NBIRTH = "NBIRTH"
MSG_TYPE_NDEATH = "NDEATH"
MSG_TYPE_NDATA = "NDATA"
MSG_TYPE_DBIRTH = "DBIRTH"
MSG_TYPE_DDEATH = "DDEATH"
MSG_TYPE_DDATA = "DDATA"


class SparkplugBEncoder:
    """
    Encoder for Sparkplug B payloads.
    
    Sparkplug B uses Google Protocol Buffers, but for simplicity
    we'll use a JSON representation that's compatible with many
    MQTT consumers.
    """
    
    def __init__(self, group_id: str, edge_node_id: str):
        self.group_id = group_id
        self.edge_node_id = edge_node_id
        self._seq = 0
        self._bd_seq = 0
    
    def _next_seq(self) -> int:
        """Get next sequence number (0-255)."""
        seq = self._seq
        self._seq = (self._seq + 1) % 256
        return seq
    
    def _next_bd_seq(self) -> int:
        """Get next birth/death sequence number."""
        bd_seq = self._bd_seq
        self._bd_seq = (self._bd_seq + 1) % 256
        return bd_seq
    
    def get_topic(self, msg_type: str, device_id: str | None = None) -> str:
        """
        Build Sparkplug B topic.
        
        Format: spBv1.0/{group_id}/{msg_type}/{edge_node_id}[/{device_id}]
        """
        if device_id:
            return f"{SPARKPLUG_NAMESPACE}/{self.group_id}/{msg_type}/{self.edge_node_id}/{device_id}"
        return f"{SPARKPLUG_NAMESPACE}/{self.group_id}/{msg_type}/{self.edge_node_id}"
    
    def encode_birth(self, metrics: list[dict[str, Any]]) -> bytes:
        """
        Encode a birth certificate payload.
        
        Birth certificates announce the node coming online with
        its available metrics.
        """
        payload = {
            "timestamp": int(time.time() * 1000),
            "seq": self._next_seq(),
            "bdSeq": self._next_bd_seq(),
            "metrics": metrics,
        }
        return json.dumps(payload).encode("utf-8")
    
    def encode_death(self) -> bytes:
        """
        Encode a death certificate payload.
        
        Death certificates announce the node going offline.
        """
        payload = {
            "timestamp": int(time.time() * 1000),
            "bdSeq": self._bd_seq,  # Same as last birth
        }
        return json.dumps(payload).encode("utf-8")
    
    def encode_data(self, data_points: list[DataPoint]) -> bytes:
        """
        Encode data points as Sparkplug B DDATA payload.
        """
        metrics = []
        for dp in data_points:
            metric = {
                "name": dp.name,
                "timestamp": int(dp.timestamp.timestamp() * 1000),
                "value": self._encode_value(dp.value),
                "dataType": self._get_data_type(dp.value),
            }
            
            # Add quality if not good
            if dp.quality.value != "good":
                metric["quality"] = dp.quality.value
            
            metrics.append(metric)
        
        payload = {
            "timestamp": int(time.time() * 1000),
            "seq": self._next_seq(),
            "metrics": metrics,
        }
        return json.dumps(payload).encode("utf-8")
    
    def _encode_value(self, value: Any) -> Any:
        """Encode value for JSON serialization."""
        if value is None:
            return None
        if isinstance(value, (bool, int, float, str)):
            return value
        if isinstance(value, bytes):
            return value.hex()
        if isinstance(value, datetime):
            return int(value.timestamp() * 1000)
        return str(value)
    
    def _get_data_type(self, value: Any) -> str:
        """Get Sparkplug B data type for a value."""
        if value is None:
            return "Unknown"
        if isinstance(value, bool):
            return "Boolean"
        if isinstance(value, int):
            return "Int64"
        if isinstance(value, float):
            return "Double"
        if isinstance(value, str):
            return "String"
        if isinstance(value, bytes):
            return "Bytes"
        return "String"


class MQTTPublisher(Publisher):
    """
    MQTT Publisher with Sparkplug B support.
    
    Publishes industrial data to an MQTT broker using secure
    connections and the Sparkplug B specification.
    
    Features:
    - TLS/mTLS encryption
    - Sparkplug B birth/death certificates
    - QoS levels 0, 1, 2
    - Automatic reconnection
    - Batch publishing
    - LWT (Last Will and Testament) for death certificate
    """
    
    def __init__(self, config: MQTTConfig):
        """
        Initialize the MQTT publisher.
        
        Args:
            config: MQTT configuration settings.
        """
        self.config = config
        self._client: mqtt.Client | None = None
        self._connected = False
        self._encoder = SparkplugBEncoder(
            group_id=config.sparkplug.group_id,
            edge_node_id=config.sparkplug.edge_node_id,
        )
        self._connect_event = asyncio.Event()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._pending_publishes: dict[int, asyncio.Future] = {}
        
    @property
    def is_connected(self) -> bool:
        """Check if connected to MQTT broker."""
        return self._connected
    
    @property
    def name(self) -> str:
        """Get publisher name."""
        return f"mqtt:{self.config.broker.url}"
    
    def _on_connect(
        self,
        client: mqtt.Client,
        userdata: Any,
        flags: dict,
        rc: int,
        properties: Any = None,
    ) -> None:
        """Callback when connected to broker."""
        if rc == 0:
            logger.info(
                "Connected to MQTT broker",
                url=self.config.broker.url,
            )
            self._connected = True
            if self._loop:
                self._loop.call_soon_threadsafe(self._connect_event.set)
        else:
            logger.error(
                "Failed to connect to MQTT broker",
                rc=rc,
                reason=mqtt.connack_string(rc),
            )
            self._connected = False
    
    def _on_disconnect(
        self,
        client: mqtt.Client,
        userdata: Any,
        rc: int,
        properties: Any = None,
    ) -> None:
        """Callback when disconnected from broker."""
        logger.warning(
            "Disconnected from MQTT broker",
            rc=rc,
        )
        self._connected = False
        if self._loop:
            self._loop.call_soon_threadsafe(self._connect_event.clear)
    
    def _on_publish(
        self,
        client: mqtt.Client,
        userdata: Any,
        mid: int,
        reason_code: Any = None,
        properties: Any = None,
    ) -> None:
        """Callback when message is published."""
        if mid in self._pending_publishes:
            future = self._pending_publishes.pop(mid)
            if self._loop and not future.done():
                self._loop.call_soon_threadsafe(future.set_result, True)
    
    async def connect(self) -> None:
        """
        Connect to the MQTT broker.
        
        Establishes a secure connection using TLS/mTLS if configured.
        Sets up the Last Will and Testament (LWT) for death certificate.
        
        Raises:
            MQTTConnectionError: If connection fails.
        """
        logger.info(
            "Connecting to MQTT broker",
            url=self.config.broker.url,
            client_id=self.config.client_id,
        )
        
        self._loop = asyncio.get_event_loop()
        
        try:
            # Create client with protocol v5
            self._client = mqtt.Client(
                client_id=self.config.client_id,
                protocol=mqtt.MQTTv5,
                callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            )
            
            # Set callbacks
            self._client.on_connect = self._on_connect
            self._client.on_disconnect = self._on_disconnect
            self._client.on_publish = self._on_publish
            
            # Configure TLS if enabled
            if self.config.tls.enabled:
                self._configure_tls()
            
            # Set Last Will and Testament (death certificate)
            if self.config.sparkplug.enabled:
                death_topic = self._encoder.get_topic(MSG_TYPE_NDEATH)
                death_payload = self._encoder.encode_death()
                self._client.will_set(
                    topic=death_topic,
                    payload=death_payload,
                    qos=1,
                    retain=False,
                )
                logger.debug("LWT configured", topic=death_topic)
            
            # Parse broker URL
            url = self.config.broker.url
            if url.startswith("mqtts://") or url.startswith("ssl://"):
                url = url.replace("mqtts://", "").replace("ssl://", "")
                port = 8883
            else:
                url = url.replace("mqtt://", "").replace("tcp://", "")
                port = 1883
            
            # Extract host and port
            if ":" in url:
                host, port_str = url.split(":")
                port = int(port_str)
            else:
                host = url
            
            # Connect asynchronously
            self._client.connect_async(
                host=host,
                port=port,
                keepalive=self.config.connection.keepalive_s,
            )
            
            # Start network loop in background
            self._client.loop_start()
            
            # Wait for connection
            try:
                await asyncio.wait_for(self._connect_event.wait(), timeout=10.0)
            except asyncio.TimeoutError:
                raise MQTTConnectionError(
                    "Connection timeout",
                    endpoint=self.config.broker.url,
                )
            
            if not self._connected:
                raise MQTTConnectionError(
                    "Failed to connect to MQTT broker",
                    endpoint=self.config.broker.url,
                )
            
        except MQTTConnectionError:
            raise
        except Exception as e:
            raise MQTTConnectionError(
                f"Failed to connect to MQTT broker: {e}",
                endpoint=self.config.broker.url,
                details={"error": str(e)},
            ) from e
    
    def _configure_tls(self) -> None:
        """Configure TLS/mTLS for the connection."""
        if self._client is None:
            return
        
        import ssl
        
        # Create SSL context
        context = ssl.create_default_context()
        
        # Load CA certificate
        if self.config.tls.ca_cert_path:
            context.load_verify_locations(self.config.tls.ca_cert_path)
        
        # Load client certificate for mTLS
        if self.config.tls.client_cert_path and self.config.tls.client_key_path:
            context.load_cert_chain(
                certfile=self.config.tls.client_cert_path,
                keyfile=self.config.tls.client_key_path,
            )
        
        # Hostname verification
        if not self.config.tls.verify_hostname:
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
        
        self._client.tls_set_context(context)
        logger.debug("TLS configured")
    
    async def disconnect(self) -> None:
        """Gracefully disconnect from the broker."""
        logger.info("Disconnecting from MQTT broker")
        
        # Publish death certificate before disconnecting
        if self._connected and self.config.sparkplug.enabled:
            try:
                await self.publish_death()
            except Exception as e:
                logger.warning("Failed to publish death certificate", error=str(e))
        
        if self._client:
            self._client.loop_stop()
            self._client.disconnect()
            self._client = None
        
        self._connected = False
        logger.info("Disconnected from MQTT broker")
    
    async def publish(self, data_points: list[DataPoint]) -> bool:
        """
        Publish data points to the broker.
        
        Uses Sparkplug B DDATA format if enabled.
        
        Args:
            data_points: List of data points to publish.
            
        Returns:
            True if published successfully.
        """
        if not self._connected or self._client is None:
            logger.warning("Cannot publish: not connected")
            return False
        
        if not data_points:
            return True
        
        try:
            if self.config.sparkplug.enabled:
                # Group by device (use the node name as device ID)
                device_data: dict[str, list[DataPoint]] = {}
                for dp in data_points:
                    device_id = dp.name.split(".")[0] if "." in dp.name else "default"
                    if device_id not in device_data:
                        device_data[device_id] = []
                    device_data[device_id].append(dp)
                
                # Publish to each device topic
                for device_id, points in device_data.items():
                    topic = self._encoder.get_topic(MSG_TYPE_DDATA, device_id)
                    payload = self._encoder.encode_data(points)
                    await self._publish_message(topic, payload)
            else:
                # Simple JSON format
                topic = f"data-bridge/{self.config.client_id}/data"
                payload = json.dumps([dp.to_dict() for dp in data_points]).encode()
                await self._publish_message(topic, payload)
            
            logger.debug(
                "Published data points",
                count=len(data_points),
            )
            return True
            
        except Exception as e:
            logger.error(
                "Failed to publish data points",
                error=str(e),
            )
            return False
    
    async def _publish_message(self, topic: str, payload: bytes) -> None:
        """Publish a single message and wait for acknowledgement."""
        if self._client is None:
            return
        
        future: asyncio.Future = asyncio.Future()
        info = self._client.publish(
            topic=topic,
            payload=payload,
            qos=self.config.publish.qos,
        )
        
        if self.config.publish.qos > 0:
            self._pending_publishes[info.mid] = future
            try:
                await asyncio.wait_for(future, timeout=5.0)
            except asyncio.TimeoutError:
                self._pending_publishes.pop(info.mid, None)
                logger.warning("Publish acknowledgement timeout", topic=topic)
    
    async def publish_birth(self) -> None:
        """
        Publish a birth certificate.
        
        Called when the edge node comes online to announce
        its available metrics.
        """
        if not self._connected or self._client is None:
            return
        
        logger.info("Publishing birth certificate")
        
        # Build metrics list for birth certificate
        metrics = [
            {
                "name": "Node Control/Rebirth",
                "timestamp": int(time.time() * 1000),
                "value": False,
                "dataType": "Boolean",
            },
            {
                "name": "Properties/Version",
                "timestamp": int(time.time() * 1000),
                "value": "1.0.0",
                "dataType": "String",
            },
        ]
        
        topic = self._encoder.get_topic(MSG_TYPE_NBIRTH)
        payload = self._encoder.encode_birth(metrics)
        await self._publish_message(topic, payload)
        
        logger.info("Birth certificate published", topic=topic)
    
    async def publish_death(self) -> None:
        """
        Publish a death certificate.
        
        Called when the edge node is going offline gracefully.
        """
        if self._client is None:
            return
        
        logger.info("Publishing death certificate")
        
        topic = self._encoder.get_topic(MSG_TYPE_NDEATH)
        payload = self._encoder.encode_death()
        
        # Publish synchronously for death (we're shutting down)
        self._client.publish(
            topic=topic,
            payload=payload,
            qos=1,
        )
        
        logger.info("Death certificate published", topic=topic)
