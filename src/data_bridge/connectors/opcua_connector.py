"""
OPC UA Connector using asyncua library.

This connector is designed to be READ-ONLY for security reasons.
It connects to OPC UA servers (SCADA, DCS, PLCs) and subscribes
to data changes without any capability to write values.

Security features:
- Read-only operations only
- Certificate-based authentication
- Encrypted connections (SignAndEncrypt)
- Audit logging of all operations
"""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any, AsyncIterator

import structlog
from asyncua import Client, ua
from asyncua.common.subscription import Subscription, DataChangeNotif
from asyncua.crypto.security_policies import SecurityPolicyBasic256Sha256

from data_bridge.core.config import OPCUAConfig
from data_bridge.core.exceptions import (
    OPCUAConnectionError,
    NodeNotFoundError,
    ReadOnlyViolationError,
)
from data_bridge.core.interfaces import Connector, DataPoint, DataQuality

logger = structlog.get_logger(__name__)


class SubscriptionHandler:
    """
    Handler for OPC UA data change notifications.
    
    Collects data changes and makes them available through an async queue.
    """
    
    def __init__(self, config: OPCUAConfig):
        self.config = config
        self.queue: asyncio.Queue[DataPoint] = asyncio.Queue(maxsize=10000)
        self._node_metadata: dict[str, dict[str, Any]] = {}
        
    def set_node_metadata(self, node_id: str, metadata: dict[str, Any]) -> None:
        """Set metadata for a node (name, unit, description)."""
        self._node_metadata[node_id] = metadata
    
    def datachange_notification(
        self, 
        node: Any, 
        val: Any, 
        data: DataChangeNotif
    ) -> None:
        """
        Called when a subscribed node value changes.
        
        This is the callback from asyncua subscription.
        """
        try:
            node_id = node.nodeid.to_string()
            metadata = self._node_metadata.get(node_id, {})
            
            # Determine data quality from OPC UA status code
            status_code = data.monitored_item.Value.StatusCode
            if status_code.is_good():
                quality = DataQuality.GOOD
            elif status_code.is_bad():
                quality = DataQuality.BAD
            else:
                quality = DataQuality.UNCERTAIN
            
            # Extract timestamps
            source_timestamp = None
            if data.monitored_item.Value.SourceTimestamp:
                source_timestamp = data.monitored_item.Value.SourceTimestamp
            
            server_timestamp = datetime.utcnow()
            if data.monitored_item.Value.ServerTimestamp:
                server_timestamp = data.monitored_item.Value.ServerTimestamp
            
            # Create data point
            data_point = DataPoint(
                node_id=node_id,
                name=metadata.get("name", node_id),
                value=val,
                timestamp=server_timestamp,
                source_timestamp=source_timestamp,
                quality=quality,
                status_code=status_code.value,
                unit=metadata.get("unit", ""),
                description=metadata.get("description", ""),
            )
            
            # Non-blocking put to queue
            try:
                self.queue.put_nowait(data_point)
            except asyncio.QueueFull:
                logger.warning(
                    "Data queue full, dropping oldest data point",
                    node_id=node_id,
                )
                # Remove oldest and add new
                try:
                    self.queue.get_nowait()
                    self.queue.put_nowait(data_point)
                except asyncio.QueueEmpty:
                    pass
                    
        except Exception as e:
            logger.error(
                "Error processing data change notification",
                error=str(e),
                node=str(node),
            )


class OPCUAConnector(Connector):
    """
    OPC UA connector for reading industrial data.
    
    This connector is strictly READ-ONLY. Any attempt to write
    values will raise a ReadOnlyViolationError.
    
    Features:
    - Async connection and subscriptions
    - Certificate-based authentication
    - Encrypted communication
    - Automatic reconnection
    - Data change subscriptions
    """
    
    def __init__(self, config: OPCUAConfig):
        """
        Initialize the OPC UA connector.
        
        Args:
            config: OPC UA configuration settings.
        """
        self.config = config
        self._client: Client | None = None
        self._subscription: Subscription | None = None
        self._handler: SubscriptionHandler | None = None
        self._connected = False
        self._subscribed_handles: list[Any] = []
        self._reconnect_task: asyncio.Task | None = None
        self._stop_event = asyncio.Event()
        
    @property
    def is_connected(self) -> bool:
        """Check if connected to OPC UA server."""
        return self._connected and self._client is not None
    
    @property
    def name(self) -> str:
        """Get connector name."""
        return f"opcua:{self.config.server_url}"
    
    async def connect(self) -> None:
        """
        Connect to the OPC UA server.
        
        Establishes a secure connection using the configured
        security mode and authentication method.
        
        Raises:
            OPCUAConnectionError: If connection fails.
        """
        logger.info(
            "Connecting to OPC UA server",
            url=self.config.server_url,
            security_mode=self.config.security_mode,
        )
        
        try:
            self._client = Client(
                url=self.config.server_url,
                timeout=self.config.connection.timeout_ms / 1000,
            )
            
            # Configure security
            await self._configure_security()
            
            # Configure authentication
            await self._configure_authentication()
            
            # Connect
            await self._client.connect()
            self._connected = True
            
            logger.info(
                "Connected to OPC UA server",
                url=self.config.server_url,
            )
            
        except Exception as e:
            self._connected = False
            raise OPCUAConnectionError(
                f"Failed to connect to OPC UA server: {e}",
                endpoint=self.config.server_url,
                details={"error": str(e)},
            ) from e
    
    async def _configure_security(self) -> None:
        """Configure security settings for the connection."""
        if self._client is None:
            return
            
        if self.config.security_mode == "None":
            return
        
        # Load certificates if configured
        if self.config.auth.type == "certificate":
            cert_path = self.config.auth.certificate_path
            key_path = self.config.auth.private_key_path
            
            if cert_path and key_path:
                await self._client.set_security(
                    SecurityPolicyBasic256Sha256,
                    certificate=cert_path,
                    private_key=key_path,
                    server_certificate=self.config.auth.server_certificate_path,
                )
                logger.debug("Security configured with certificates")
    
    async def _configure_authentication(self) -> None:
        """Configure authentication for the connection."""
        if self._client is None:
            return
            
        if self.config.auth.type == "username":
            username = self.config.auth.username
            password = self.config.auth.password
            if username and password:
                self._client.set_user(username)
                self._client.set_password(password)
                logger.debug("Username authentication configured")
    
    async def disconnect(self) -> None:
        """Gracefully disconnect from the OPC UA server."""
        logger.info("Disconnecting from OPC UA server")
        
        self._stop_event.set()
        
        # Cancel reconnect task if running
        if self._reconnect_task and not self._reconnect_task.done():
            self._reconnect_task.cancel()
            try:
                await self._reconnect_task
            except asyncio.CancelledError:
                pass
        
        # Unsubscribe
        if self._subscription:
            try:
                await self._subscription.delete()
            except Exception as e:
                logger.warning("Error deleting subscription", error=str(e))
            self._subscription = None
        
        # Disconnect client
        if self._client:
            try:
                await self._client.disconnect()
            except Exception as e:
                logger.warning("Error disconnecting client", error=str(e))
            self._client = None
        
        self._connected = False
        logger.info("Disconnected from OPC UA server")
    
    async def subscribe(self) -> None:
        """
        Subscribe to configured OPC UA nodes.
        
        Sets up data change subscriptions for all nodes
        defined in the configuration.
        """
        if not self.is_connected or self._client is None:
            raise OPCUAConnectionError(
                "Cannot subscribe: not connected",
                endpoint=self.config.server_url,
            )
        
        logger.info(
            "Setting up subscriptions",
            node_count=len(self.config.nodes),
        )
        
        # Create handler and subscription
        self._handler = SubscriptionHandler(self.config)
        self._subscription = await self._client.create_subscription(
            period=100,  # Check every 100ms
            handler=self._handler,
        )
        
        # Subscribe to each node
        for node_config in self.config.nodes:
            try:
                node = self._client.get_node(node_config.node_id)
                
                # Store metadata for the handler
                self._handler.set_node_metadata(
                    node_config.node_id,
                    {
                        "name": node_config.name,
                        "unit": node_config.unit,
                        "description": node_config.description,
                    },
                )
                
                # Create monitored item
                handle = await self._subscription.subscribe_data_change(
                    node,
                    sampling_interval=node_config.sampling_interval_ms,
                )
                self._subscribed_handles.append(handle)
                
                logger.debug(
                    "Subscribed to node",
                    node_id=node_config.node_id,
                    name=node_config.name,
                    sampling_interval_ms=node_config.sampling_interval_ms,
                )
                
            except Exception as e:
                logger.error(
                    "Failed to subscribe to node",
                    node_id=node_config.node_id,
                    error=str(e),
                )
                raise NodeNotFoundError(
                    node_config.node_id,
                    {"error": str(e)},
                ) from e
        
        logger.info(
            "Subscriptions established",
            subscribed_count=len(self._subscribed_handles),
        )
    
    async def read_values(self) -> list[DataPoint]:
        """
        Read current values from all subscribed nodes.
        
        This performs a synchronous read of all configured nodes
        and returns their current values.
        
        Returns:
            List of DataPoint objects with current values.
        """
        if not self.is_connected or self._client is None:
            raise OPCUAConnectionError(
                "Cannot read: not connected",
                endpoint=self.config.server_url,
            )
        
        data_points: list[DataPoint] = []
        
        for node_config in self.config.nodes:
            try:
                node = self._client.get_node(node_config.node_id)
                data_value = await node.read_data_value()
                
                # Determine quality
                if data_value.StatusCode.is_good():
                    quality = DataQuality.GOOD
                elif data_value.StatusCode.is_bad():
                    quality = DataQuality.BAD
                else:
                    quality = DataQuality.UNCERTAIN
                
                data_point = DataPoint(
                    node_id=node_config.node_id,
                    name=node_config.name,
                    value=data_value.Value.Value,
                    timestamp=data_value.ServerTimestamp or datetime.utcnow(),
                    source_timestamp=data_value.SourceTimestamp,
                    quality=quality,
                    status_code=data_value.StatusCode.value,
                    unit=node_config.unit,
                    description=node_config.description,
                )
                data_points.append(data_point)
                
            except Exception as e:
                logger.error(
                    "Failed to read node value",
                    node_id=node_config.node_id,
                    error=str(e),
                )
                # Add a BAD quality data point
                data_points.append(DataPoint(
                    node_id=node_config.node_id,
                    name=node_config.name,
                    value=None,
                    quality=DataQuality.BAD,
                    status_code=ua.StatusCodes.BadNodeIdUnknown,
                ))
        
        return data_points
    
    async def stream(self) -> AsyncIterator[DataPoint]:
        """
        Stream data points as they arrive from subscriptions.
        
        Yields DataPoint objects as they are received from
        the OPC UA subscription handler.
        
        Yields:
            DataPoint objects from subscriptions.
        """
        if self._handler is None:
            raise OPCUAConnectionError(
                "Cannot stream: not subscribed",
                endpoint=self.config.server_url,
            )
        
        while not self._stop_event.is_set():
            try:
                # Wait for data with timeout
                data_point = await asyncio.wait_for(
                    self._handler.queue.get(),
                    timeout=1.0,
                )
                yield data_point
            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                break
    
    async def start_auto_reconnect(self) -> None:
        """
        Start automatic reconnection loop.
        
        Monitors connection and attempts to reconnect
        if the connection is lost.
        """
        self._stop_event.clear()
        self._reconnect_task = asyncio.create_task(self._reconnect_loop())
    
    async def _reconnect_loop(self) -> None:
        """Internal reconnection loop."""
        attempts = 0
        max_attempts = self.config.connection.max_reconnect_attempts
        
        while not self._stop_event.is_set():
            if not self._connected:
                attempts += 1
                
                if max_attempts > 0 and attempts > max_attempts:
                    logger.error(
                        "Max reconnection attempts reached",
                        attempts=attempts,
                    )
                    break
                
                logger.info(
                    "Attempting to reconnect",
                    attempt=attempts,
                    max_attempts=max_attempts if max_attempts > 0 else "infinite",
                )
                
                try:
                    await self.connect()
                    await self.subscribe()
                    attempts = 0  # Reset on success
                except Exception as e:
                    logger.warning(
                        "Reconnection failed",
                        error=str(e),
                        retry_in_seconds=self.config.connection.reconnect_interval_s,
                    )
            
            await asyncio.sleep(self.config.connection.reconnect_interval_s)
    
    # =========================================================================
    # Security: Block all write operations
    # =========================================================================
    
    async def write_value(self, node_id: str, value: Any) -> None:
        """
        BLOCKED: Write operations are not allowed.
        
        This connector is designed to be READ-ONLY for security.
        
        Raises:
            ReadOnlyViolationError: Always.
        """
        raise ReadOnlyViolationError(
            f"write_value({node_id})",
            {"attempted_value": str(value)},
        )
    
    async def call_method(self, node_id: str, method_id: str, *args: Any) -> None:
        """
        BLOCKED: Method calls are not allowed.
        
        Raises:
            ReadOnlyViolationError: Always.
        """
        raise ReadOnlyViolationError(
            f"call_method({node_id}, {method_id})",
            {"args": str(args)},
        )
