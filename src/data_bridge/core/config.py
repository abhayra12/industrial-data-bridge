"""
Configuration models using Pydantic.

Handles loading and validation of YAML configuration files.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, Field, field_validator
from pydantic_settings import BaseSettings


# ============================================================================
# OPC UA Configuration
# ============================================================================

class OPCUANodeConfig(BaseModel):
    """Configuration for a single OPC UA node to subscribe to."""
    
    node_id: str = Field(..., description="OPC UA Node ID (e.g., 'ns=2;s=Tag.Name')")
    name: str = Field(..., description="Friendly name for the node")
    description: str = Field(default="", description="Human-readable description")
    unit: str = Field(default="", description="Engineering unit")
    sampling_interval_ms: int = Field(default=1000, ge=100, description="Sampling interval in milliseconds")
    deadband: float = Field(default=0.0, ge=0.0, description="Deadband filter value")


class OPCUAAuthConfig(BaseModel):
    """OPC UA authentication configuration."""
    
    type: Literal["anonymous", "username", "certificate"] = Field(default="anonymous")
    username_env: str | None = Field(default=None, description="Environment variable for username")
    password_env: str | None = Field(default=None, description="Environment variable for password")
    certificate_path: str | None = Field(default=None, description="Path to client certificate")
    private_key_path: str | None = Field(default=None, description="Path to private key")
    server_certificate_path: str | None = Field(default=None, description="Path to server certificate")
    
    @property
    def username(self) -> str | None:
        """Get username from environment."""
        if self.username_env:
            return os.getenv(self.username_env)
        return None
    
    @property
    def password(self) -> str | None:
        """Get password from environment."""
        if self.password_env:
            return os.getenv(self.password_env)
        return None


class OPCUAConnectionConfig(BaseModel):
    """OPC UA connection settings."""
    
    timeout_ms: int = Field(default=10000, ge=1000)
    session_timeout_ms: int = Field(default=3600000, ge=60000)
    reconnect_interval_s: int = Field(default=5, ge=1)
    max_reconnect_attempts: int = Field(default=-1, description="-1 for infinite")


class OPCUAConfig(BaseModel):
    """Complete OPC UA configuration."""
    
    server_url: str = Field(..., description="OPC UA server endpoint URL")
    security_mode: Literal["None", "Sign", "SignAndEncrypt"] = Field(default="SignAndEncrypt")
    security_policy: Literal["None", "Basic256", "Basic256Sha256"] = Field(default="Basic256Sha256")
    auth: OPCUAAuthConfig = Field(default_factory=OPCUAAuthConfig)
    connection: OPCUAConnectionConfig = Field(default_factory=OPCUAConnectionConfig)
    nodes: list[OPCUANodeConfig] = Field(default_factory=list)
    
    @field_validator("server_url")
    @classmethod
    def validate_server_url(cls, v: str) -> str:
        if not v.startswith("opc.tcp://"):
            raise ValueError("OPC UA server URL must start with 'opc.tcp://'")
        return v


# ============================================================================
# MQTT / Sparkplug B Configuration
# ============================================================================

class SparkplugConfig(BaseModel):
    """Sparkplug B protocol configuration."""
    
    enabled: bool = Field(default=True)
    group_id: str = Field(default="DefaultGroup", description="Sparkplug group ID")
    edge_node_id: str = Field(default="EdgeNode1", description="Sparkplug edge node ID")


class MQTTTLSConfig(BaseModel):
    """MQTT TLS/mTLS configuration."""
    
    enabled: bool = Field(default=True)
    ca_cert_path: str | None = Field(default=None)
    client_cert_path: str | None = Field(default=None)
    client_key_path: str | None = Field(default=None)
    verify_hostname: bool = Field(default=True)


class MQTTConnectionConfig(BaseModel):
    """MQTT connection settings."""
    
    keepalive_s: int = Field(default=60, ge=10)
    clean_session: bool = Field(default=False)
    reconnect_interval_s: int = Field(default=5, ge=1)


class MQTTPublishConfig(BaseModel):
    """MQTT publishing settings."""
    
    qos: Literal[0, 1, 2] = Field(default=1)
    batch_size: int = Field(default=100, ge=1)
    batch_interval_ms: int = Field(default=1000, ge=100)


class MQTTBrokerConfig(BaseModel):
    """MQTT broker configuration."""
    
    url: str = Field(..., description="MQTT broker URL")
    
    @field_validator("url")
    @classmethod
    def validate_broker_url(cls, v: str) -> str:
        if not v.startswith(("mqtt://", "mqtts://", "tcp://", "ssl://")):
            raise ValueError("MQTT broker URL must start with mqtt://, mqtts://, tcp://, or ssl://")
        return v


class MQTTConfig(BaseModel):
    """Complete MQTT configuration."""
    
    broker: MQTTBrokerConfig
    client_id: str = Field(default="data-bridge-client")
    sparkplug: SparkplugConfig = Field(default_factory=SparkplugConfig)
    tls: MQTTTLSConfig = Field(default_factory=MQTTTLSConfig)
    connection: MQTTConnectionConfig = Field(default_factory=MQTTConnectionConfig)
    publish: MQTTPublishConfig = Field(default_factory=MQTTPublishConfig)


# ============================================================================
# Buffer Configuration
# ============================================================================

class SQLiteBufferConfig(BaseModel):
    """SQLite buffer configuration."""
    
    path: str = Field(default="/data/buffer.db")
    max_size_mb: int = Field(default=500, ge=10)
    retention_hours: int = Field(default=168, ge=1)  # 7 days


class BufferForwardConfig(BaseModel):
    """Buffer forwarding settings."""
    
    batch_size: int = Field(default=1000, ge=1)
    interval_ms: int = Field(default=100, ge=10)
    max_retries: int = Field(default=3, ge=0)
    retry_delay_ms: int = Field(default=1000, ge=100)


class BufferConfig(BaseModel):
    """Complete buffer configuration."""
    
    type: Literal["sqlite", "redis"] = Field(default="sqlite")
    sqlite: SQLiteBufferConfig = Field(default_factory=SQLiteBufferConfig)
    forward: BufferForwardConfig = Field(default_factory=BufferForwardConfig)


# ============================================================================
# Pipeline Configuration
# ============================================================================

class DuckDBDestinationConfig(BaseModel):
    """DuckDB destination configuration."""
    
    path: str = Field(default="/data/warehouse.duckdb")


class PipelineDestinationConfig(BaseModel):
    """Pipeline destination configuration."""
    
    type: Literal["duckdb", "postgres", "bigquery", "snowflake"] = Field(default="duckdb")
    duckdb: DuckDBDestinationConfig = Field(default_factory=DuckDBDestinationConfig)


class PipelineSchemaConfig(BaseModel):
    """Pipeline schema settings."""
    
    auto_evolve: bool = Field(default=True)
    naming_convention: Literal["snake_case", "camel_case"] = Field(default="snake_case")


class PipelineConfig(BaseModel):
    """Complete dlt pipeline configuration."""
    
    enabled: bool = Field(default=False)
    name: str = Field(default="industrial_data")
    destination: PipelineDestinationConfig = Field(default_factory=PipelineDestinationConfig)
    schema_config: PipelineSchemaConfig = Field(default_factory=PipelineSchemaConfig, alias="schema")


# ============================================================================
# Observability Configuration
# ============================================================================

class MetricsConfig(BaseModel):
    """Prometheus metrics configuration."""
    
    enabled: bool = Field(default=True)
    port: int = Field(default=9090, ge=1024, le=65535)
    path: str = Field(default="/metrics")


class HealthConfig(BaseModel):
    """Health check configuration."""
    
    enabled: bool = Field(default=True)
    port: int = Field(default=8080, ge=1024, le=65535)
    path: str = Field(default="/health")


class ObservabilityConfig(BaseModel):
    """Complete observability configuration."""
    
    metrics: MetricsConfig = Field(default_factory=MetricsConfig)
    health: HealthConfig = Field(default_factory=HealthConfig)


# ============================================================================
# Anonymization Configuration
# ============================================================================

class AnonymizationConfig(BaseModel):
    """Data anonymization settings for IP sovereignty."""
    
    enabled: bool = Field(default=False)
    strip_metadata: bool = Field(default=True)
    tag_mapping: dict[str, str] = Field(default_factory=dict)


# ============================================================================
# Audit Configuration
# ============================================================================

class AuditConfig(BaseModel):
    """Audit logging configuration."""
    
    enabled: bool = Field(default=True)
    log_path: str = Field(default="/var/log/data-bridge/audit.log")
    sign_logs: bool = Field(default=True)
    signing_key_env: str = Field(default="AUDIT_SIGNING_KEY")
    
    @property
    def signing_key(self) -> str | None:
        """Get signing key from environment."""
        return os.getenv(self.signing_key_env)


class LoggingConfig(BaseModel):
    """Logging configuration."""
    
    level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = Field(default="INFO")
    format: Literal["json", "console"] = Field(default="json")


class DataBridgeConfig(BaseModel):
    """Main data bridge configuration."""
    
    name: str = Field(default="data-bridge")
    logging: LoggingConfig = Field(default_factory=LoggingConfig)
    audit: AuditConfig = Field(default_factory=AuditConfig)


# ============================================================================
# Root Settings
# ============================================================================

class Settings(BaseSettings):
    """
    Root settings that combines all configuration sections.
    
    Can be loaded from:
    - YAML configuration file
    - Environment variables (prefixed with DATA_BRIDGE_)
    """
    
    data_bridge: DataBridgeConfig = Field(default_factory=DataBridgeConfig)
    opcua: OPCUAConfig | None = None
    mqtt: MQTTConfig | None = None
    buffer: BufferConfig = Field(default_factory=BufferConfig)
    pipeline: PipelineConfig = Field(default_factory=PipelineConfig)
    observability: ObservabilityConfig = Field(default_factory=ObservabilityConfig)
    anonymization: AnonymizationConfig = Field(default_factory=AnonymizationConfig)
    
    model_config = {
        "env_prefix": "DATA_BRIDGE_",
        "env_nested_delimiter": "__",
    }
    
    @classmethod
    def from_yaml(cls, path: str | Path) -> "Settings":
        """Load settings from a YAML file."""
        path = Path(path)
        if not path.exists():
            raise FileNotFoundError(f"Configuration file not found: {path}")
        
        with open(path) as f:
            data = yaml.safe_load(f)
        
        return cls.model_validate(data)
    
    @classmethod
    def from_yaml_or_defaults(cls, path: str | Path | None = None) -> "Settings":
        """Load settings from YAML if exists, otherwise use defaults."""
        if path is None:
            return cls()
        
        path = Path(path)
        if path.exists():
            return cls.from_yaml(path)
        return cls()
