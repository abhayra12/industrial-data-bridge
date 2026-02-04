"""
Abstract base classes defining the interfaces for Data Bridge components.

These interfaces ensure consistent behavior across different implementations
of connectors, buffers, and publishers.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, AsyncIterator
from uuid import UUID, uuid4


class DataQuality(Enum):
    """OPC UA data quality indicators."""
    
    GOOD = "good"
    BAD = "bad"
    UNCERTAIN = "uncertain"


@dataclass
class DataPoint:
    """
    Represents a single data point from an industrial source.
    
    This is the core data structure that flows through the entire pipeline.
    """
    
    # Unique identifier for this data point
    id: UUID = field(default_factory=uuid4)
    
    # Source identification
    node_id: str = ""  # Original OPC UA node ID
    name: str = ""  # Friendly name
    
    # Value and metadata
    value: Any = None
    timestamp: datetime = field(default_factory=datetime.utcnow)
    source_timestamp: datetime | None = None  # Timestamp from OPC UA server
    
    # Quality indicators
    quality: DataQuality = DataQuality.GOOD
    status_code: int = 0  # OPC UA status code
    
    # Context
    unit: str = ""
    description: str = ""
    
    # Tracking
    received_at: datetime = field(default_factory=datetime.utcnow)
    
    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary for serialization."""
        return {
            "id": str(self.id),
            "node_id": self.node_id,
            "name": self.name,
            "value": self.value,
            "timestamp": self.timestamp.isoformat(),
            "source_timestamp": self.source_timestamp.isoformat() if self.source_timestamp else None,
            "quality": self.quality.value,
            "status_code": self.status_code,
            "unit": self.unit,
            "description": self.description,
            "received_at": self.received_at.isoformat(),
        }
    
    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "DataPoint":
        """Create from dictionary."""
        return cls(
            id=UUID(data["id"]) if "id" in data else uuid4(),
            node_id=data.get("node_id", ""),
            name=data.get("name", ""),
            value=data.get("value"),
            timestamp=datetime.fromisoformat(data["timestamp"]) if "timestamp" in data else datetime.utcnow(),
            source_timestamp=datetime.fromisoformat(data["source_timestamp"]) if data.get("source_timestamp") else None,
            quality=DataQuality(data.get("quality", "good")),
            status_code=data.get("status_code", 0),
            unit=data.get("unit", ""),
            description=data.get("description", ""),
            received_at=datetime.fromisoformat(data["received_at"]) if "received_at" in data else datetime.utcnow(),
        )


@dataclass
class BufferedBatch:
    """A batch of data points retrieved from the buffer."""
    
    id: UUID = field(default_factory=uuid4)
    data_points: list[DataPoint] = field(default_factory=list)
    created_at: datetime = field(default_factory=datetime.utcnow)
    
    @property
    def size(self) -> int:
        """Number of data points in the batch."""
        return len(self.data_points)
    
    @property
    def is_empty(self) -> bool:
        """Check if batch is empty."""
        return len(self.data_points) == 0


class Connector(ABC):
    """
    Abstract base class for data source connectors.
    
    Connectors are responsible for:
    - Connecting to industrial data sources (OPC UA, Modbus, etc.)
    - Subscribing to data changes
    - Converting raw data to DataPoint format
    - Handling connection lifecycle
    """
    
    @property
    @abstractmethod
    def is_connected(self) -> bool:
        """Check if connector is currently connected."""
        pass
    
    @property
    @abstractmethod
    def name(self) -> str:
        """Get connector name for logging."""
        pass
    
    @abstractmethod
    async def connect(self) -> None:
        """
        Establish connection to the data source.
        
        Raises:
            ConnectionError: If connection fails.
        """
        pass
    
    @abstractmethod
    async def disconnect(self) -> None:
        """Gracefully disconnect from the data source."""
        pass
    
    @abstractmethod
    async def subscribe(self) -> None:
        """
        Subscribe to configured data nodes.
        
        This should set up subscriptions for real-time data changes.
        """
        pass
    
    @abstractmethod
    async def read_values(self) -> list[DataPoint]:
        """
        Read current values from all subscribed nodes.
        
        Returns:
            List of DataPoint objects with current values.
        """
        pass
    
    @abstractmethod
    def stream(self) -> AsyncIterator[DataPoint]:
        """
        Stream data points as they arrive.
        
        Yields:
            DataPoint objects as they are received.
        """
        pass


class Buffer(ABC):
    """
    Abstract base class for local data buffers.
    
    Buffers are responsible for:
    - Storing data points locally for resilience
    - Handling network outages (store-and-forward)
    - Managing data retention and size limits
    - Providing atomic batch operations
    """
    
    @property
    @abstractmethod
    def name(self) -> str:
        """Get buffer name for logging."""
        pass
    
    @abstractmethod
    async def initialize(self) -> None:
        """
        Initialize the buffer (create tables, etc.).
        
        Should be called once before any other operations.
        """
        pass
    
    @abstractmethod
    async def write(self, data_points: list[DataPoint]) -> None:
        """
        Write data points to the buffer.
        
        Args:
            data_points: List of data points to store.
            
        Raises:
            BufferWriteError: If writing fails.
            BufferFullError: If buffer is full.
        """
        pass
    
    @abstractmethod
    async def read_pending(self, batch_size: int = 1000) -> BufferedBatch:
        """
        Read pending (unsent) data points.
        
        Args:
            batch_size: Maximum number of points to return.
            
        Returns:
            BufferedBatch containing the data points.
        """
        pass
    
    @abstractmethod
    async def mark_sent(self, batch_id: UUID) -> None:
        """
        Mark a batch as successfully sent.
        
        Args:
            batch_id: ID of the batch to mark as sent.
        """
        pass
    
    @abstractmethod
    async def get_stats(self) -> dict[str, Any]:
        """
        Get buffer statistics.
        
        Returns:
            Dict with keys like 'pending_count', 'total_count', 'size_mb'.
        """
        pass
    
    @abstractmethod
    async def cleanup(self) -> int:
        """
        Remove old data based on retention policy.
        
        Returns:
            Number of records removed.
        """
        pass
    
    @abstractmethod
    async def close(self) -> None:
        """Close the buffer and release resources."""
        pass


class Publisher(ABC):
    """
    Abstract base class for data publishers.
    
    Publishers are responsible for:
    - Connecting to message brokers (MQTT, etc.)
    - Publishing data points in the appropriate format
    - Handling acknowledgements and retries
    - Managing connection lifecycle
    """
    
    @property
    @abstractmethod
    def is_connected(self) -> bool:
        """Check if publisher is currently connected."""
        pass
    
    @property
    @abstractmethod
    def name(self) -> str:
        """Get publisher name for logging."""
        pass
    
    @abstractmethod
    async def connect(self) -> None:
        """
        Connect to the message broker.
        
        Raises:
            ConnectionError: If connection fails.
        """
        pass
    
    @abstractmethod
    async def disconnect(self) -> None:
        """Gracefully disconnect from the broker."""
        pass
    
    @abstractmethod
    async def publish(self, data_points: list[DataPoint]) -> bool:
        """
        Publish data points to the broker.
        
        Args:
            data_points: List of data points to publish.
            
        Returns:
            True if published successfully, False otherwise.
        """
        pass
    
    @abstractmethod
    async def publish_birth(self) -> None:
        """
        Publish a birth certificate (Sparkplug B).
        
        Called when the edge node comes online.
        """
        pass
    
    @abstractmethod
    async def publish_death(self) -> None:
        """
        Publish a death certificate (Sparkplug B).
        
        Called when the edge node is going offline gracefully.
        """
        pass


class AuditLogger(ABC):
    """
    Abstract base class for audit logging.
    
    Audit loggers are responsible for:
    - Recording all data access operations
    - Providing tamper-evident logs
    - Supporting compliance requirements
    """
    
    @abstractmethod
    async def log_read(
        self,
        node_ids: list[str],
        timestamp: datetime,
        success: bool,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Log a read operation."""
        pass
    
    @abstractmethod
    async def log_publish(
        self,
        count: int,
        destination: str,
        timestamp: datetime,
        success: bool,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Log a publish operation."""
        pass
    
    @abstractmethod
    async def log_error(
        self,
        operation: str,
        error: Exception,
        timestamp: datetime,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Log an error."""
        pass
