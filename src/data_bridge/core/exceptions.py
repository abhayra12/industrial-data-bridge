"""
Custom exceptions for the Data Bridge application.

Provides a hierarchy of exceptions for different error scenarios.
"""

from __future__ import annotations


class DataBridgeError(Exception):
    """Base exception for all Data Bridge errors."""
    
    def __init__(self, message: str, details: dict | None = None):
        super().__init__(message)
        self.message = message
        self.details = details or {}
    
    def __str__(self) -> str:
        if self.details:
            return f"{self.message} | Details: {self.details}"
        return self.message


class ConfigurationError(DataBridgeError):
    """Raised when there's an error in configuration."""
    pass


class ConnectionError(DataBridgeError):
    """Raised when a connection fails."""
    
    def __init__(
        self, 
        message: str, 
        endpoint: str | None = None,
        details: dict | None = None
    ):
        super().__init__(message, details)
        self.endpoint = endpoint


class OPCUAConnectionError(ConnectionError):
    """Raised when OPC UA connection fails."""
    pass


class MQTTConnectionError(ConnectionError):
    """Raised when MQTT connection fails."""
    pass


class BufferError(DataBridgeError):
    """Raised when there's an error with the local buffer."""
    pass


class BufferFullError(BufferError):
    """Raised when the buffer is full and cannot accept more data."""
    pass


class BufferReadError(BufferError):
    """Raised when reading from buffer fails."""
    pass


class BufferWriteError(BufferError):
    """Raised when writing to buffer fails."""
    pass


class SecurityError(DataBridgeError):
    """Raised when there's a security-related error."""
    pass


class CertificateError(SecurityError):
    """Raised when there's an error with certificates."""
    pass


class AuthenticationError(SecurityError):
    """Raised when authentication fails."""
    pass


class AuditError(DataBridgeError):
    """Raised when audit logging fails."""
    pass


class PipelineError(DataBridgeError):
    """Raised when there's an error in the dlt pipeline."""
    pass


class SchemaError(PipelineError):
    """Raised when there's a schema evolution error."""
    pass


class DestinationError(PipelineError):
    """Raised when loading to destination fails."""
    pass


class DataValidationError(DataBridgeError):
    """Raised when data validation fails."""
    pass


class NodeNotFoundError(DataBridgeError):
    """Raised when an OPC UA node is not found."""
    
    def __init__(self, node_id: str, details: dict | None = None):
        super().__init__(f"Node not found: {node_id}", details)
        self.node_id = node_id


class ReadOnlyViolationError(SecurityError):
    """
    Raised when a write operation is attempted.
    
    This is a critical security exception - the connector is designed
    to be read-only to prevent accidental control of industrial equipment.
    """
    
    def __init__(self, operation: str, details: dict | None = None):
        super().__init__(
            f"Write operation blocked: {operation}. This connector is READ-ONLY.",
            details
        )
        self.operation = operation
