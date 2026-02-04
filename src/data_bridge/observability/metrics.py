"""
Prometheus metrics for monitoring.

Exposes metrics about the data bridge operation including:
- Data points processed
- Buffer statistics
- Connection status
- Latency measurements
"""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram, start_http_server
import structlog

logger = structlog.get_logger(__name__)


class MetricsCollector:
    """
    Prometheus metrics collector for Data Bridge.
    
    Provides metrics for monitoring the health and performance
    of the data bridge components.
    """
    
    def __init__(self, port: int = 9090):
        """
        Initialize the metrics collector.
        
        Args:
            port: Port to expose metrics on.
        """
        self.port = port
        self._initialized = False
        
        # Define metrics
        self.data_points_received = Counter(
            "data_bridge_data_points_received_total",
            "Total number of data points received from OPC UA",
            ["source", "quality"],
        )
        
        self.data_points_published = Counter(
            "data_bridge_data_points_published_total",
            "Total number of data points published to MQTT",
            ["destination"],
        )
        
        self.data_points_buffered = Gauge(
            "data_bridge_buffer_pending_count",
            "Number of data points pending in buffer",
        )
        
        self.buffer_size_bytes = Gauge(
            "data_bridge_buffer_size_bytes",
            "Size of the buffer in bytes",
        )
        
        self.opcua_connected = Gauge(
            "data_bridge_opcua_connected",
            "Whether OPC UA connection is active (1=connected, 0=disconnected)",
        )
        
        self.mqtt_connected = Gauge(
            "data_bridge_mqtt_connected",
            "Whether MQTT connection is active (1=connected, 0=disconnected)",
        )
        
        self.read_latency = Histogram(
            "data_bridge_opcua_read_latency_seconds",
            "Latency of OPC UA read operations",
            buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0],
        )
        
        self.publish_latency = Histogram(
            "data_bridge_mqtt_publish_latency_seconds",
            "Latency of MQTT publish operations",
            buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0],
        )
        
        self.errors_total = Counter(
            "data_bridge_errors_total",
            "Total number of errors",
            ["component", "type"],
        )
        
        self.last_successful_read = Gauge(
            "data_bridge_last_successful_read_timestamp",
            "Timestamp of last successful OPC UA read",
        )
        
        self.last_successful_publish = Gauge(
            "data_bridge_last_successful_publish_timestamp",
            "Timestamp of last successful MQTT publish",
        )
    
    def start_server(self) -> None:
        """Start the metrics HTTP server."""
        if self._initialized:
            return
        
        try:
            start_http_server(self.port)
            self._initialized = True
            logger.info("Metrics server started", port=self.port)
        except Exception as e:
            logger.error("Failed to start metrics server", error=str(e))
    
    def record_data_points_received(
        self,
        count: int,
        source: str = "opcua",
        quality: str = "good",
    ) -> None:
        """Record data points received."""
        self.data_points_received.labels(
            source=source,
            quality=quality,
        ).inc(count)
    
    def record_data_points_published(
        self,
        count: int,
        destination: str = "mqtt",
    ) -> None:
        """Record data points published."""
        self.data_points_published.labels(destination=destination).inc(count)
    
    def update_buffer_stats(self, pending_count: int, size_bytes: int) -> None:
        """Update buffer statistics."""
        self.data_points_buffered.set(pending_count)
        self.buffer_size_bytes.set(size_bytes)
    
    def set_opcua_connected(self, connected: bool) -> None:
        """Set OPC UA connection status."""
        self.opcua_connected.set(1 if connected else 0)
    
    def set_mqtt_connected(self, connected: bool) -> None:
        """Set MQTT connection status."""
        self.mqtt_connected.set(1 if connected else 0)
    
    def observe_read_latency(self, seconds: float) -> None:
        """Record OPC UA read latency."""
        self.read_latency.observe(seconds)
    
    def observe_publish_latency(self, seconds: float) -> None:
        """Record MQTT publish latency."""
        self.publish_latency.observe(seconds)
    
    def record_error(self, component: str, error_type: str) -> None:
        """Record an error."""
        self.errors_total.labels(
            component=component,
            type=error_type,
        ).inc()
    
    def update_last_successful_read(self, timestamp: float) -> None:
        """Update last successful read timestamp."""
        self.last_successful_read.set(timestamp)
    
    def update_last_successful_publish(self, timestamp: float) -> None:
        """Update last successful publish timestamp."""
        self.last_successful_publish.set(timestamp)
