"""Unit tests for security components."""

import pytest
import tempfile
from datetime import datetime
from uuid import uuid4

from data_bridge.core.config import AnonymizationConfig
from data_bridge.core.interfaces import DataPoint, DataQuality
from data_bridge.security.anonymizer import DataAnonymizer
from data_bridge.security.audit import FileAuditLogger


class TestDataAnonymizer:
    """Tests for DataAnonymizer."""
    
    def test_anonymizer_disabled(self, sample_data_points):
        """Test that disabled anonymizer passes through data."""
        config = AnonymizationConfig(enabled=False)
        anonymizer = DataAnonymizer(config)
        
        for dp in sample_data_points:
            result = anonymizer.anonymize(dp)
            assert result.node_id == dp.node_id
            assert result.name == dp.name
    
    def test_anonymizer_with_mapping(self):
        """Test anonymization with explicit mapping."""
        config = AnonymizationConfig(
            enabled=True,
            tag_mapping={
                "ns=2;s=Kiln.Temperature": "Sensor_A_001",
            },
        )
        anonymizer = DataAnonymizer(config)
        
        dp = DataPoint(
            node_id="ns=2;s=Kiln.Temperature",
            name="kiln_temperature",
            value=850.0,
        )
        
        result = anonymizer.anonymize(dp)
        assert result.name == "Sensor_A_001"
        assert "Kiln" not in result.node_id
    
    def test_auto_mapping(self):
        """Test automatic mapping generation."""
        config = AnonymizationConfig(enabled=True)
        anonymizer = DataAnonymizer(config)
        
        dp = DataPoint(
            node_id="ns=2;s=SecretTag",
            name="secret_tag",
            value=100,
        )
        
        result = anonymizer.anonymize(dp)
        assert result.name.startswith("Sensor_")
        assert "Secret" not in result.name
    
    def test_metadata_stripping(self):
        """Test metadata stripping."""
        config = AnonymizationConfig(enabled=True, strip_metadata=True)
        anonymizer = DataAnonymizer(config)
        
        dp = DataPoint(
            node_id="ns=2;s=Tag",
            name="tag",
            value=100,
            unit="bar",
            description="Sensitive description",
        )
        
        result = anonymizer.anonymize(dp)
        assert result.unit == ""
        assert result.description == ""
    
    def test_batch_anonymization(self, sample_data_points):
        """Test batch anonymization."""
        config = AnonymizationConfig(enabled=True)
        anonymizer = DataAnonymizer(config)
        
        results = anonymizer.anonymize_batch(sample_data_points)
        assert len(results) == len(sample_data_points)
        
        for result in results:
            assert "Kiln" not in result.name
            assert "Pump" not in result.name


class TestFileAuditLogger:
    """Tests for FileAuditLogger."""
    
    @pytest.mark.asyncio
    async def test_log_read(self):
        """Test logging read operations."""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".log", delete=False) as f:
            log_path = f.name
        
        logger = FileAuditLogger(log_path, signing_key="test-key")
        
        await logger.log_read(
            node_ids=["ns=2;s=Tag1", "ns=2;s=Tag2"],
            timestamp=datetime.utcnow(),
            success=True,
        )
        
        # Read log file
        with open(log_path) as f:
            content = f.read()
        
        assert "READ" in content
        assert "Tag1" in content
    
    @pytest.mark.asyncio
    async def test_log_signing(self):
        """Test log entry signing."""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".log", delete=False) as f:
            log_path = f.name
        
        logger = FileAuditLogger(log_path, signing_key="test-key", sign_logs=True)
        
        await logger.log_publish(
            count=10,
            destination="mqtt://broker",
            timestamp=datetime.utcnow(),
            success=True,
        )
        
        # Verify integrity
        is_valid, errors = FileAuditLogger.verify_log_integrity(log_path, "test-key")
        assert is_valid, f"Integrity check failed: {errors}"
    
    @pytest.mark.asyncio
    async def test_hash_chain(self):
        """Test hash chain integrity."""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".log", delete=False) as f:
            log_path = f.name
        
        logger = FileAuditLogger(log_path, signing_key="test-key")
        
        # Write multiple entries
        for i in range(5):
            await logger.log_read(
                node_ids=[f"ns=2;s=Tag{i}"],
                timestamp=datetime.utcnow(),
                success=True,
            )
        
        # Verify chain
        is_valid, errors = FileAuditLogger.verify_log_integrity(log_path, "test-key")
        assert is_valid
