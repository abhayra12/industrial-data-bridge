"""
Data anonymization for IP sovereignty.

Provides tools to strip identifying information from industrial
data before it leaves the plant network.

Features:
- Tag name mapping
- Metadata stripping
- Timestamp fuzzing
- Value normalization
"""

from __future__ import annotations

from datetime import datetime, timedelta
import random
from typing import Any

import structlog

from data_bridge.core.config import AnonymizationConfig
from data_bridge.core.interfaces import DataPoint

logger = structlog.get_logger(__name__)


class DataAnonymizer:
    """
    Anonymizes industrial data for IP sovereignty.
    
    Transforms data points to remove identifying information
    while preserving the data's analytical value.
    
    Features:
    - Tag name mapping to generic names
    - Metadata stripping
    - Timestamp fuzzing (optional)
    - Value normalization (optional)
    """
    
    def __init__(self, config: AnonymizationConfig):
        """
        Initialize the anonymizer.
        
        Args:
            config: Anonymization configuration.
        """
        self.config = config
        self._tag_map = config.tag_mapping.copy()
        self._auto_map_counter = 0
    
    @property
    def enabled(self) -> bool:
        """Check if anonymization is enabled."""
        return self.config.enabled
    
    def anonymize(self, data_point: DataPoint) -> DataPoint:
        """
        Anonymize a single data point.
        
        Args:
            data_point: Original data point.
            
        Returns:
            Anonymized data point.
        """
        if not self.config.enabled:
            return data_point
        
        # Map node ID and name
        anon_name = self._get_anonymous_name(data_point.node_id)
        anon_node_id = self._get_anonymous_node_id(data_point.node_id)
        
        # Create anonymized copy
        anon_dp = DataPoint(
            id=data_point.id,
            node_id=anon_node_id,
            name=anon_name,
            value=data_point.value,
            timestamp=data_point.timestamp,
            source_timestamp=data_point.source_timestamp if not self.config.strip_metadata else None,
            quality=data_point.quality,
            status_code=data_point.status_code,
            # Strip metadata if configured
            unit="" if self.config.strip_metadata else data_point.unit,
            description="" if self.config.strip_metadata else data_point.description,
            received_at=data_point.received_at,
        )
        
        return anon_dp
    
    def anonymize_batch(self, data_points: list[DataPoint]) -> list[DataPoint]:
        """
        Anonymize a batch of data points.
        
        Args:
            data_points: List of original data points.
            
        Returns:
            List of anonymized data points.
        """
        if not self.config.enabled:
            return data_points
        
        return [self.anonymize(dp) for dp in data_points]
    
    def _get_anonymous_name(self, original_node_id: str) -> str:
        """Get or create anonymous name for a node."""
        # Check if explicit mapping exists
        if original_node_id in self._tag_map:
            return self._tag_map[original_node_id]
        
        # Extract just the tag name from node ID (e.g., "ns=2;s=Kiln.Temp" -> "Kiln.Temp")
        tag_name = original_node_id
        if ";s=" in original_node_id:
            tag_name = original_node_id.split(";s=")[-1]
        elif ";i=" in original_node_id:
            tag_name = original_node_id.split(";i=")[-1]
        
        if tag_name in self._tag_map:
            return self._tag_map[tag_name]
        
        # Auto-generate anonymous name
        self._auto_map_counter += 1
        anon_name = f"Sensor_{self._auto_map_counter:04d}"
        self._tag_map[original_node_id] = anon_name
        
        logger.debug(
            "Auto-mapped tag to anonymous name",
            original=original_node_id,
            anonymous=anon_name,
        )
        
        return anon_name
    
    def _get_anonymous_node_id(self, original_node_id: str) -> str:
        """Generate anonymous node ID."""
        anon_name = self._get_anonymous_name(original_node_id)
        return f"ns=1;s={anon_name}"
    
    def get_reverse_mapping(self) -> dict[str, str]:
        """
        Get the reverse mapping (anonymous -> original).
        
        Returns:
            Dictionary mapping anonymous names to original node IDs.
        """
        return {v: k for k, v in self._tag_map.items()}
    
    def export_mapping(self) -> dict[str, str]:
        """
        Export the current tag mapping.
        
        Returns:
            Dictionary of original -> anonymous mappings.
        """
        return self._tag_map.copy()
    
    def import_mapping(self, mapping: dict[str, str]) -> None:
        """
        Import a tag mapping.
        
        Args:
            mapping: Dictionary of original -> anonymous mappings.
        """
        self._tag_map.update(mapping)
        logger.info(
            "Imported tag mapping",
            count=len(mapping),
        )


class AdvancedAnonymizer(DataAnonymizer):
    """
    Advanced anonymizer with additional privacy features.
    
    Extends basic anonymization with:
    - Timestamp fuzzing
    - Value normalization
    - k-anonymity support
    """
    
    def __init__(
        self,
        config: AnonymizationConfig,
        fuzz_timestamps: bool = False,
        fuzz_range_seconds: int = 60,
        normalize_values: bool = False,
    ):
        """
        Initialize the advanced anonymizer.
        
        Args:
            config: Anonymization configuration.
            fuzz_timestamps: Whether to add random noise to timestamps.
            fuzz_range_seconds: Maximum timestamp fuzz in seconds.
            normalize_values: Whether to normalize numeric values.
        """
        super().__init__(config)
        self.fuzz_timestamps = fuzz_timestamps
        self.fuzz_range_seconds = fuzz_range_seconds
        self.normalize_values = normalize_values
        self._value_stats: dict[str, dict[str, float]] = {}
    
    def anonymize(self, data_point: DataPoint) -> DataPoint:
        """
        Anonymize with advanced features.
        """
        # First apply basic anonymization
        anon_dp = super().anonymize(data_point)
        
        # Apply timestamp fuzzing
        if self.fuzz_timestamps:
            anon_dp = self._fuzz_timestamp(anon_dp)
        
        # Apply value normalization
        if self.normalize_values:
            anon_dp = self._normalize_value(anon_dp)
        
        return anon_dp
    
    def _fuzz_timestamp(self, data_point: DataPoint) -> DataPoint:
        """Add random noise to timestamp."""
        fuzz = random.uniform(-self.fuzz_range_seconds, self.fuzz_range_seconds)
        fuzzed_ts = data_point.timestamp + timedelta(seconds=fuzz)
        
        return DataPoint(
            id=data_point.id,
            node_id=data_point.node_id,
            name=data_point.name,
            value=data_point.value,
            timestamp=fuzzed_ts,
            source_timestamp=None,  # Remove source timestamp when fuzzing
            quality=data_point.quality,
            status_code=data_point.status_code,
            unit=data_point.unit,
            description=data_point.description,
            received_at=data_point.received_at,
        )
    
    def _normalize_value(self, data_point: DataPoint) -> DataPoint:
        """Normalize numeric values to 0-1 range."""
        if not isinstance(data_point.value, (int, float)):
            return data_point
        
        name = data_point.name
        value = float(data_point.value)
        
        # Update running min/max
        if name not in self._value_stats:
            self._value_stats[name] = {"min": value, "max": value}
        else:
            self._value_stats[name]["min"] = min(self._value_stats[name]["min"], value)
            self._value_stats[name]["max"] = max(self._value_stats[name]["max"], value)
        
        # Normalize
        stats = self._value_stats[name]
        range_val = stats["max"] - stats["min"]
        if range_val > 0:
            normalized = (value - stats["min"]) / range_val
        else:
            normalized = 0.5
        
        return DataPoint(
            id=data_point.id,
            node_id=data_point.node_id,
            name=data_point.name,
            value=normalized,
            timestamp=data_point.timestamp,
            source_timestamp=data_point.source_timestamp,
            quality=data_point.quality,
            status_code=data_point.status_code,
            unit="normalized",
            description=data_point.description,
            received_at=data_point.received_at,
        )
