"""Unit tests for configuration handling."""

import pytest
import tempfile
from pathlib import Path

import yaml

from data_bridge.core.config import Settings, OPCUAConfig, MQTTConfig


class TestSettings:
    """Tests for Settings configuration."""
    
    def test_default_settings(self):
        """Test creating settings with defaults."""
        settings = Settings()
        assert settings.data_bridge.name == "data-bridge"
        assert settings.buffer.type == "sqlite"
    
    def test_load_from_yaml(self, tmp_path):
        """Test loading settings from YAML file."""
        config_data = {
            "data_bridge": {
                "name": "test-bridge",
                "logging": {"level": "DEBUG"},
            },
            "opcua": {
                "server_url": "opc.tcp://localhost:4840",
                "nodes": [
                    {
                        "node_id": "ns=2;s=Tag1",
                        "name": "tag1",
                        "sampling_interval_ms": 500,
                    }
                ],
            },
            "mqtt": {
                "broker": {"url": "mqtt://localhost:1883"},
                "client_id": "test-client",
            },
        }
        
        config_path = tmp_path / "config.yaml"
        with open(config_path, "w") as f:
            yaml.dump(config_data, f)
        
        settings = Settings.from_yaml(config_path)
        
        assert settings.data_bridge.name == "test-bridge"
        assert settings.data_bridge.logging.level == "DEBUG"
        assert settings.opcua is not None
        assert settings.opcua.server_url == "opc.tcp://localhost:4840"
        assert len(settings.opcua.nodes) == 1
        assert settings.mqtt is not None
        assert settings.mqtt.client_id == "test-client"
    
    def test_opcua_url_validation(self):
        """Test OPC UA URL validation."""
        with pytest.raises(ValueError, match="must start with 'opc.tcp://'"):
            OPCUAConfig(
                server_url="http://localhost:4840",
                nodes=[],
            )
    
    def test_mqtt_url_validation(self):
        """Test MQTT URL validation."""
        from data_bridge.core.config import MQTTBrokerConfig
        
        with pytest.raises(ValueError):
            MQTTBrokerConfig(url="http://localhost:1883")
    
    def test_missing_config_file(self):
        """Test handling of missing config file."""
        with pytest.raises(FileNotFoundError):
            Settings.from_yaml("/nonexistent/config.yaml")
    
    def test_from_yaml_or_defaults(self, tmp_path):
        """Test loading with fallback to defaults."""
        # Non-existent file should return defaults
        settings = Settings.from_yaml_or_defaults(
            tmp_path / "nonexistent.yaml"
        )
        assert settings.data_bridge.name == "data-bridge"
        
        # None should return defaults
        settings = Settings.from_yaml_or_defaults(None)
        assert settings.data_bridge.name == "data-bridge"
