"""Unit tests for the SQLite buffer."""

import pytest
from datetime import datetime
from uuid import uuid4

from data_bridge.buffer.sqlite_buffer import SQLiteBuffer
from data_bridge.core.config import BufferConfig
from data_bridge.core.interfaces import DataPoint, DataQuality


@pytest.fixture
async def buffer(tmp_path) -> SQLiteBuffer:
    """Create and initialize a test buffer."""
    config = BufferConfig()
    config.sqlite.path = str(tmp_path / "test_buffer.db")
    
    buffer = SQLiteBuffer(config)
    await buffer.initialize()
    yield buffer
    await buffer.close()


class TestSQLiteBuffer:
    """Tests for SQLiteBuffer."""
    
    @pytest.mark.asyncio
    async def test_initialize(self, tmp_path):
        """Test buffer initialization."""
        config = BufferConfig()
        config.sqlite.path = str(tmp_path / "test_buffer.db")
        
        buffer = SQLiteBuffer(config)
        await buffer.initialize()
        
        stats = await buffer.get_stats()
        assert stats["initialized"] is True
        assert stats["pending_count"] == 0
        
        await buffer.close()
    
    @pytest.mark.asyncio
    async def test_write_and_read(self, buffer, sample_data_points):
        """Test writing and reading data points."""
        # Write data points
        await buffer.write(sample_data_points)
        
        # Check stats
        stats = await buffer.get_stats()
        assert stats["pending_count"] == len(sample_data_points)
        
        # Read pending
        batch = await buffer.read_pending()
        assert batch.size == len(sample_data_points)
        assert not batch.is_empty
    
    @pytest.mark.asyncio
    async def test_mark_sent(self, buffer, sample_data_points):
        """Test marking batch as sent."""
        await buffer.write(sample_data_points)
        
        # Read pending
        batch = await buffer.read_pending()
        
        # Mark as sent
        await buffer.mark_sent(batch.id)
        
        # Should have no pending
        stats = await buffer.get_stats()
        assert stats["pending_count"] == 0
    
    @pytest.mark.asyncio
    async def test_batch_size_limit(self, buffer):
        """Test batch size limiting."""
        # Create many data points
        data_points = [
            DataPoint(
                node_id=f"ns=2;s=Tag{i}",
                name=f"tag_{i}",
                value=i,
                timestamp=datetime.utcnow(),
            )
            for i in range(100)
        ]
        
        await buffer.write(data_points)
        
        # Read with limit
        batch = await buffer.read_pending(batch_size=10)
        assert batch.size == 10
    
    @pytest.mark.asyncio
    async def test_empty_read(self, buffer):
        """Test reading from empty buffer."""
        batch = await buffer.read_pending()
        assert batch.is_empty
        assert batch.size == 0
    
    @pytest.mark.asyncio
    async def test_value_serialization(self, buffer):
        """Test that various value types are serialized correctly."""
        data_points = [
            DataPoint(node_id="ns=2;s=Int", name="int", value=42),
            DataPoint(node_id="ns=2;s=Float", name="float", value=3.14),
            DataPoint(node_id="ns=2;s=String", name="string", value="hello"),
            DataPoint(node_id="ns=2;s=Bool", name="bool", value=True),
            DataPoint(node_id="ns=2;s=None", name="none", value=None),
            DataPoint(node_id="ns=2;s=List", name="list", value=[1, 2, 3]),
        ]
        
        await buffer.write(data_points)
        batch = await buffer.read_pending()
        
        # Check values are preserved
        values = {dp.name: dp.value for dp in batch.data_points}
        assert values["int"] == 42
        assert values["float"] == 3.14
        assert values["string"] == "hello"
        assert values["bool"] is True
        assert values["none"] is None
        assert values["list"] == [1, 2, 3]
