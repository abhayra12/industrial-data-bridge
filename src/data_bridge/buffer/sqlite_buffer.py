"""
SQLite-based buffer for store-and-forward functionality.

This buffer stores data points locally when the network is unavailable,
ensuring no data loss during outages. Data is forwarded when connectivity
is restored.

Features:
- Persistent storage survives restarts
- Atomic batch operations
- Configurable retention policy
- Size limits with automatic cleanup
- Optimized for high write throughput
"""

from __future__ import annotations

import asyncio
import json
import os
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import aiosqlite
import structlog

from data_bridge.core.config import BufferConfig
from data_bridge.core.exceptions import BufferError, BufferWriteError, BufferReadError
from data_bridge.core.interfaces import Buffer, BufferedBatch, DataPoint

logger = structlog.get_logger(__name__)

# SQL statements
CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS data_points (
    id TEXT PRIMARY KEY,
    node_id TEXT NOT NULL,
    name TEXT NOT NULL,
    value TEXT,
    timestamp TEXT NOT NULL,
    source_timestamp TEXT,
    quality TEXT NOT NULL,
    status_code INTEGER NOT NULL,
    unit TEXT,
    description TEXT,
    received_at TEXT NOT NULL,
    batch_id TEXT,
    sent_at TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
"""

CREATE_INDEXES_SQL = """
CREATE INDEX IF NOT EXISTS idx_data_points_sent ON data_points(sent_at);
CREATE INDEX IF NOT EXISTS idx_data_points_batch ON data_points(batch_id);
CREATE INDEX IF NOT EXISTS idx_data_points_timestamp ON data_points(timestamp);
CREATE INDEX IF NOT EXISTS idx_data_points_created ON data_points(created_at);
"""

INSERT_DATA_POINT_SQL = """
INSERT INTO data_points (
    id, node_id, name, value, timestamp, source_timestamp,
    quality, status_code, unit, description, received_at, created_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
"""

SELECT_PENDING_SQL = """
SELECT id, node_id, name, value, timestamp, source_timestamp,
       quality, status_code, unit, description, received_at
FROM data_points
WHERE sent_at IS NULL
ORDER BY timestamp ASC
LIMIT ?;
"""

UPDATE_BATCH_SQL = """
UPDATE data_points
SET batch_id = ?
WHERE id IN ({placeholders})
AND sent_at IS NULL;
"""

MARK_SENT_SQL = """
UPDATE data_points
SET sent_at = ?
WHERE batch_id = ?;
"""

DELETE_OLD_SQL = """
DELETE FROM data_points
WHERE created_at < ?;
"""

COUNT_PENDING_SQL = """
SELECT COUNT(*) FROM data_points WHERE sent_at IS NULL;
"""

COUNT_TOTAL_SQL = """
SELECT COUNT(*) FROM data_points;
"""


class SQLiteBuffer(Buffer):
    """
    SQLite-based buffer for reliable data storage.
    
    Provides store-and-forward capability to handle network
    outages and ensure no data loss.
    
    Features:
    - WAL mode for high write performance
    - Batch operations for efficiency
    - Automatic cleanup based on retention policy
    - Size monitoring and limits
    """
    
    def __init__(self, config: BufferConfig):
        """
        Initialize the SQLite buffer.
        
        Args:
            config: Buffer configuration settings.
        """
        self.config = config
        self._db_path = config.sqlite.path
        self._db: aiosqlite.Connection | None = None
        self._lock = asyncio.Lock()
        self._initialized = False
        
    @property
    def name(self) -> str:
        """Get buffer name."""
        return f"sqlite:{self._db_path}"
    
    async def initialize(self) -> None:
        """
        Initialize the buffer database.
        
        Creates the database file and tables if they don't exist.
        Configures SQLite for optimal performance.
        """
        if self._initialized:
            return
        
        logger.info("Initializing SQLite buffer", path=self._db_path)
        
        try:
            # Ensure directory exists
            db_dir = Path(self._db_path).parent
            db_dir.mkdir(parents=True, exist_ok=True)
            
            # Open database connection
            self._db = await aiosqlite.connect(self._db_path)
            
            # Configure for performance
            await self._db.execute("PRAGMA journal_mode=WAL;")
            await self._db.execute("PRAGMA synchronous=NORMAL;")
            await self._db.execute("PRAGMA temp_store=MEMORY;")
            await self._db.execute("PRAGMA mmap_size=268435456;")  # 256MB
            await self._db.execute("PRAGMA cache_size=-64000;")  # 64MB
            
            # Create tables and indexes
            await self._db.execute(CREATE_TABLE_SQL)
            await self._db.executescript(CREATE_INDEXES_SQL)
            await self._db.commit()
            
            self._initialized = True
            
            logger.info(
                "SQLite buffer initialized",
                path=self._db_path,
            )
            
        except Exception as e:
            raise BufferError(
                f"Failed to initialize buffer: {e}",
                {"path": self._db_path},
            ) from e
    
    async def write(self, data_points: list[DataPoint]) -> None:
        """
        Write data points to the buffer.
        
        Args:
            data_points: List of data points to store.
            
        Raises:
            BufferWriteError: If writing fails.
        """
        if not self._initialized or self._db is None:
            raise BufferWriteError(
                "Buffer not initialized",
                {"path": self._db_path},
            )
        
        if not data_points:
            return
        
        async with self._lock:
            try:
                now = datetime.utcnow().isoformat()
                
                # Prepare batch insert
                values = [
                    (
                        str(dp.id),
                        dp.node_id,
                        dp.name,
                        json.dumps(dp.value) if dp.value is not None else None,
                        dp.timestamp.isoformat(),
                        dp.source_timestamp.isoformat() if dp.source_timestamp else None,
                        dp.quality.value,
                        dp.status_code,
                        dp.unit,
                        dp.description,
                        dp.received_at.isoformat(),
                        now,
                    )
                    for dp in data_points
                ]
                
                await self._db.executemany(INSERT_DATA_POINT_SQL, values)
                await self._db.commit()
                
                logger.debug(
                    "Wrote data points to buffer",
                    count=len(data_points),
                )
                
            except Exception as e:
                raise BufferWriteError(
                    f"Failed to write to buffer: {e}",
                    {"count": len(data_points)},
                ) from e
    
    async def read_pending(self, batch_size: int = 1000) -> BufferedBatch:
        """
        Read pending (unsent) data points.
        
        Assigns a batch ID to the retrieved records for tracking.
        
        Args:
            batch_size: Maximum number of points to return.
            
        Returns:
            BufferedBatch containing the data points.
        """
        if not self._initialized or self._db is None:
            raise BufferReadError(
                "Buffer not initialized",
                {"path": self._db_path},
            )
        
        async with self._lock:
            try:
                # Fetch pending records
                cursor = await self._db.execute(SELECT_PENDING_SQL, (batch_size,))
                rows = await cursor.fetchall()
                
                if not rows:
                    return BufferedBatch()
                
                # Create batch ID
                batch_id = uuid4()
                
                # Convert rows to DataPoint objects
                data_points = []
                row_ids = []
                
                for row in rows:
                    row_ids.append(row[0])
                    
                    value = json.loads(row[3]) if row[3] else None
                    
                    dp = DataPoint(
                        id=UUID(row[0]),
                        node_id=row[1],
                        name=row[2],
                        value=value,
                        timestamp=datetime.fromisoformat(row[4]),
                        source_timestamp=datetime.fromisoformat(row[5]) if row[5] else None,
                        quality=DataPoint.from_dict({"quality": row[6]}).quality,
                        status_code=row[7],
                        unit=row[8] or "",
                        description=row[9] or "",
                        received_at=datetime.fromisoformat(row[10]),
                    )
                    data_points.append(dp)
                
                # Assign batch ID to these records
                placeholders = ",".join("?" * len(row_ids))
                update_sql = UPDATE_BATCH_SQL.format(placeholders=placeholders)
                await self._db.execute(update_sql, [str(batch_id)] + row_ids)
                await self._db.commit()
                
                logger.debug(
                    "Read pending data points",
                    count=len(data_points),
                    batch_id=str(batch_id),
                )
                
                return BufferedBatch(
                    id=batch_id,
                    data_points=data_points,
                )
                
            except Exception as e:
                raise BufferReadError(
                    f"Failed to read from buffer: {e}",
                    {"batch_size": batch_size},
                ) from e
    
    async def mark_sent(self, batch_id: UUID) -> None:
        """
        Mark a batch as successfully sent.
        
        Args:
            batch_id: ID of the batch to mark as sent.
        """
        if not self._initialized or self._db is None:
            return
        
        async with self._lock:
            try:
                now = datetime.utcnow().isoformat()
                await self._db.execute(MARK_SENT_SQL, (now, str(batch_id)))
                await self._db.commit()
                
                logger.debug(
                    "Marked batch as sent",
                    batch_id=str(batch_id),
                )
                
            except Exception as e:
                logger.error(
                    "Failed to mark batch as sent",
                    batch_id=str(batch_id),
                    error=str(e),
                )
    
    async def get_stats(self) -> dict[str, Any]:
        """
        Get buffer statistics.
        
        Returns:
            Dict with pending_count, total_count, size_mb.
        """
        if not self._initialized or self._db is None:
            return {
                "pending_count": 0,
                "total_count": 0,
                "size_mb": 0.0,
                "initialized": False,
            }
        
        async with self._lock:
            try:
                # Count pending
                cursor = await self._db.execute(COUNT_PENDING_SQL)
                pending = (await cursor.fetchone())[0]
                
                # Count total
                cursor = await self._db.execute(COUNT_TOTAL_SQL)
                total = (await cursor.fetchone())[0]
                
                # Get file size
                size_mb = 0.0
                if os.path.exists(self._db_path):
                    size_bytes = os.path.getsize(self._db_path)
                    # Also check WAL file
                    wal_path = f"{self._db_path}-wal"
                    if os.path.exists(wal_path):
                        size_bytes += os.path.getsize(wal_path)
                    size_mb = size_bytes / (1024 * 1024)
                
                return {
                    "pending_count": pending,
                    "total_count": total,
                    "size_mb": round(size_mb, 2),
                    "max_size_mb": self.config.sqlite.max_size_mb,
                    "retention_hours": self.config.sqlite.retention_hours,
                    "initialized": True,
                }
                
            except Exception as e:
                logger.error("Failed to get buffer stats", error=str(e))
                return {
                    "pending_count": -1,
                    "total_count": -1,
                    "size_mb": -1,
                    "error": str(e),
                }
    
    async def cleanup(self) -> int:
        """
        Remove old data based on retention policy.
        
        Removes data older than the configured retention period.
        
        Returns:
            Number of records removed.
        """
        if not self._initialized or self._db is None:
            return 0
        
        async with self._lock:
            try:
                # Calculate cutoff time
                retention_hours = self.config.sqlite.retention_hours
                cutoff = datetime.utcnow() - timedelta(hours=retention_hours)
                cutoff_str = cutoff.isoformat()
                
                # Delete old records
                cursor = await self._db.execute(DELETE_OLD_SQL, (cutoff_str,))
                deleted = cursor.rowcount
                await self._db.commit()
                
                if deleted > 0:
                    logger.info(
                        "Cleaned up old buffer records",
                        deleted=deleted,
                        retention_hours=retention_hours,
                    )
                    
                    # Vacuum to reclaim space
                    await self._db.execute("VACUUM;")
                
                return deleted
                
            except Exception as e:
                logger.error("Failed to cleanup buffer", error=str(e))
                return 0
    
    async def close(self) -> None:
        """Close the buffer and release resources."""
        if self._db:
            try:
                await self._db.close()
            except Exception as e:
                logger.warning("Error closing buffer", error=str(e))
            self._db = None
        
        self._initialized = False
        logger.info("SQLite buffer closed")
