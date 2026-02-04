"""Test configuration and fixtures."""

import asyncio
from datetime import datetime
from typing import AsyncGenerator, Generator
from uuid import uuid4

import pytest

from data_bridge.core.config import (
    Settings,
    OPCUAConfig,
    OPCUANodeConfig,
    OPCUAAuthConfig,
    OPCUAConnectionConfig,
    MQTTConfig,
    MQTTBrokerConfig,
    BufferConfig,
)
from data_bridge.core.interfaces import DataPoint, DataQuality


@pytest.fixture
def sample_data_points() -> list[DataPoint]:
    """Create sample data points for testing."""
    return [
        DataPoint(
            id=uuid4(),
            node_id="ns=2;s=Kiln.Temperature",
            name="kiln_temperature",
            value=850.5,
            timestamp=datetime.utcnow(),
            quality=DataQuality.GOOD,
            status_code=0,
            unit="°C",
            description="Rotary kiln temperature",
        ),
        DataPoint(
            id=uuid4(),
            node_id="ns=2;s=Kiln.RotationSpeed",
            name="rotation_speed",
            value=2.5,
            timestamp=datetime.utcnow(),
            quality=DataQuality.GOOD,
            status_code=0,
            unit="RPM",
            description="Kiln rotation speed",
        ),
        DataPoint(
            id=uuid4(),
            node_id="ns=2;s=Pump.Pressure",
            name="pump_pressure",
            value=4.5,
            timestamp=datetime.utcnow(),
            quality=DataQuality.GOOD,
            status_code=0,
            unit="bar",
            description="Pump pressure",
        ),
    ]


@pytest.fixture
def opcua_config() -> OPCUAConfig:
    """Create sample OPC UA configuration."""
    return OPCUAConfig(
        server_url="opc.tcp://localhost:4840",
        security_mode="None",
        security_policy="None",
        auth=OPCUAAuthConfig(type="anonymous"),
        connection=OPCUAConnectionConfig(),
        nodes=[
            OPCUANodeConfig(
                node_id="ns=2;s=Kiln.Temperature",
                name="kiln_temperature",
                unit="°C",
                sampling_interval_ms=1000,
            ),
            OPCUANodeConfig(
                node_id="ns=2;s=Kiln.RotationSpeed",
                name="rotation_speed",
                unit="RPM",
                sampling_interval_ms=500,
            ),
        ],
    )


@pytest.fixture
def mqtt_config() -> MQTTConfig:
    """Create sample MQTT configuration."""
    return MQTTConfig(
        broker=MQTTBrokerConfig(url="mqtt://localhost:1883"),
        client_id="test-client",
    )


@pytest.fixture
def buffer_config(tmp_path) -> BufferConfig:
    """Create buffer configuration with temporary path."""
    config = BufferConfig()
    config.sqlite.path = str(tmp_path / "test_buffer.db")
    return config


@pytest.fixture
def settings(tmp_path) -> Settings:
    """Create complete settings for testing."""
    return Settings(
        opcua=OPCUAConfig(
            server_url="opc.tcp://localhost:4840",
            security_mode="None",
            security_policy="None",
            nodes=[],
        ),
        mqtt=MQTTConfig(
            broker=MQTTBrokerConfig(url="mqtt://localhost:1883"),
        ),
        buffer=BufferConfig(
            sqlite={"path": str(tmp_path / "buffer.db")},
        ),
    )
