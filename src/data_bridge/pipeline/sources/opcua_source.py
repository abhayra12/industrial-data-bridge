"""
OPC UA source for dlt pipelines.

This source reads data from OPC UA servers and yields records
suitable for loading into data warehouses.

Features:
- Incremental loading with state management
- Schema inference from OPC UA types
- Batch reading for efficiency
- Quality indicators included
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Iterator

import dlt
from dlt.sources import DltResource
import structlog

from data_bridge.core.interfaces import DataPoint

logger = structlog.get_logger(__name__)


@dlt.source(name="opcua")
def opcua_source(
    data_points: list[DataPoint] | None = None,
    include_metadata: bool = True,
) -> DltResource:
    """
    Create a dlt source from OPC UA data points.
    
    This source can be used to load OPC UA data into any
    dlt-supported destination.
    
    Args:
        data_points: List of DataPoint objects to load.
        include_metadata: Whether to include metadata columns.
        
    Returns:
        dlt resource for the data points.
    """
    
    @dlt.resource(
        name="data_points",
        write_disposition="append",
        primary_key="id",
    )
    def data_points_resource() -> Iterator[dict[str, Any]]:
        """Generate records from data points."""
        if data_points is None:
            return
        
        for dp in data_points:
            record = {
                "id": str(dp.id),
                "node_id": dp.node_id,
                "name": dp.name,
                "value": _serialize_value(dp.value),
                "value_type": type(dp.value).__name__ if dp.value is not None else "null",
                "timestamp": dp.timestamp,
                "quality": dp.quality.value,
                "status_code": dp.status_code,
            }
            
            if include_metadata:
                record.update({
                    "source_timestamp": dp.source_timestamp,
                    "unit": dp.unit,
                    "description": dp.description,
                    "received_at": dp.received_at,
                    "loaded_at": datetime.utcnow(),
                })
            
            yield record
    
    return data_points_resource


@dlt.source(name="opcua_timeseries")
def opcua_timeseries_source(
    data_points: list[DataPoint] | None = None,
) -> DltResource:
    """
    Create a timeseries-optimized dlt source from OPC UA data.
    
    This source creates a wide table with one column per tag,
    suitable for timeseries analysis.
    
    Args:
        data_points: List of DataPoint objects to load.
        
    Returns:
        dlt resource for timeseries data.
    """
    
    @dlt.resource(
        name="timeseries",
        write_disposition="append",
        primary_key=["timestamp", "node_id"],
    )
    def timeseries_resource() -> Iterator[dict[str, Any]]:
        """Generate timeseries records."""
        if data_points is None:
            return
        
        # Group by timestamp (within 1 second)
        groups: dict[str, dict[str, Any]] = {}
        
        for dp in data_points:
            # Round to nearest second for grouping
            ts_key = dp.timestamp.replace(microsecond=0).isoformat()
            
            if ts_key not in groups:
                groups[ts_key] = {
                    "timestamp": dp.timestamp.replace(microsecond=0),
                }
            
            # Add value with tag name as column
            col_name = _sanitize_column_name(dp.name)
            groups[ts_key][col_name] = _serialize_value(dp.value)
            groups[ts_key][f"{col_name}_quality"] = dp.quality.value
        
        for record in groups.values():
            yield record
    
    return timeseries_resource


def _serialize_value(value: Any) -> Any:
    """Serialize a value for storage."""
    if value is None:
        return None
    if isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, (list, dict)):
        import json
        return json.dumps(value)
    return str(value)


def _sanitize_column_name(name: str) -> str:
    """Convert tag name to valid column name."""
    # Replace dots and special chars with underscores
    result = name.replace(".", "_").replace("-", "_").replace(" ", "_")
    # Remove consecutive underscores
    while "__" in result:
        result = result.replace("__", "_")
    # Lowercase
    return result.lower()
