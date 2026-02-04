"""
Industrial Data Pipeline using dlt.

This module provides the main pipeline class for loading industrial
data into various destinations (DuckDB, PostgreSQL, BigQuery, etc.).

Features:
- Automatic schema inference and evolution
- Incremental loading with state management
- Multiple destination support
- Retry handling
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import dlt
from dlt.pipeline import Pipeline
import structlog

from data_bridge.core.config import PipelineConfig
from data_bridge.core.exceptions import PipelineError, DestinationError
from data_bridge.core.interfaces import DataPoint
from data_bridge.pipeline.sources.opcua_source import opcua_source, opcua_timeseries_source

logger = structlog.get_logger(__name__)


class IndustrialDataPipeline:
    """
    Main pipeline for loading industrial data using dlt.
    
    Provides a high-level interface for loading OPC UA and MQTT
    data into various destinations with automatic schema management.
    
    Features:
    - Automatic schema evolution
    - Incremental loading
    - Multiple destination support
    - Batch processing
    """
    
    def __init__(self, config: PipelineConfig):
        """
        Initialize the pipeline.
        
        Args:
            config: Pipeline configuration settings.
        """
        self.config = config
        self._pipeline: Pipeline | None = None
        self._initialized = False
    
    @property
    def name(self) -> str:
        """Get pipeline name."""
        return self.config.name
    
    def initialize(self) -> None:
        """
        Initialize the dlt pipeline.
        
        Sets up the pipeline with the configured destination.
        """
        if self._initialized:
            return
        
        logger.info(
            "Initializing data pipeline",
            name=self.config.name,
            destination=self.config.destination.type,
        )
        
        try:
            # Create pipeline based on destination type
            destination = self._get_destination()
            
            self._pipeline = dlt.pipeline(
                pipeline_name=self.config.name,
                destination=destination,
                dataset_name="industrial_data",
            )
            
            self._initialized = True
            
            logger.info(
                "Pipeline initialized",
                name=self.config.name,
                destination=self.config.destination.type,
            )
            
        except Exception as e:
            raise PipelineError(
                f"Failed to initialize pipeline: {e}",
                {"name": self.config.name},
            ) from e
    
    def _get_destination(self) -> Any:
        """Get dlt destination based on configuration."""
        dest_type = self.config.destination.type
        
        if dest_type == "duckdb":
            db_path = self.config.destination.duckdb.path
            # Ensure directory exists
            Path(db_path).parent.mkdir(parents=True, exist_ok=True)
            return dlt.destinations.duckdb(db_path)
        
        elif dest_type == "postgres":
            # Connection string from environment
            import os
            conn_string = os.getenv("POSTGRES_CONNECTION_STRING")
            if not conn_string:
                raise PipelineError(
                    "POSTGRES_CONNECTION_STRING environment variable not set",
                )
            return dlt.destinations.postgres(conn_string)
        
        elif dest_type == "bigquery":
            return dlt.destinations.bigquery()
        
        elif dest_type == "snowflake":
            return dlt.destinations.snowflake()
        
        else:
            raise PipelineError(
                f"Unsupported destination type: {dest_type}",
                {"supported": ["duckdb", "postgres", "bigquery", "snowflake"]},
            )
    
    def load_data_points(
        self,
        data_points: list[DataPoint],
        table_name: str = "data_points",
        include_metadata: bool = True,
    ) -> dict[str, Any]:
        """
        Load data points into the destination.
        
        Args:
            data_points: List of DataPoint objects to load.
            table_name: Name of the destination table.
            include_metadata: Whether to include metadata columns.
            
        Returns:
            Load information dictionary.
            
        Raises:
            DestinationError: If loading fails.
        """
        if not self._initialized or self._pipeline is None:
            self.initialize()
        
        if not data_points:
            logger.debug("No data points to load")
            return {"loaded": 0}
        
        try:
            logger.debug(
                "Loading data points",
                count=len(data_points),
                table=table_name,
            )
            
            # Create source
            source = opcua_source(
                data_points=data_points,
                include_metadata=include_metadata,
            )
            
            # Run pipeline
            load_info = self._pipeline.run(source)
            
            logger.info(
                "Data points loaded",
                count=len(data_points),
                table=table_name,
                load_id=load_info.load_id,
            )
            
            return {
                "loaded": len(data_points),
                "load_id": load_info.load_id,
                "destination": self.config.destination.type,
            }
            
        except Exception as e:
            raise DestinationError(
                f"Failed to load data points: {e}",
                {"count": len(data_points), "table": table_name},
            ) from e
    
    def load_timeseries(
        self,
        data_points: list[DataPoint],
        table_name: str = "timeseries",
    ) -> dict[str, Any]:
        """
        Load data points as timeseries data.
        
        Creates a wide table with one column per tag.
        
        Args:
            data_points: List of DataPoint objects to load.
            table_name: Name of the destination table.
            
        Returns:
            Load information dictionary.
        """
        if not self._initialized or self._pipeline is None:
            self.initialize()
        
        if not data_points:
            return {"loaded": 0}
        
        try:
            source = opcua_timeseries_source(data_points=data_points)
            load_info = self._pipeline.run(source)
            
            return {
                "loaded": len(data_points),
                "load_id": load_info.load_id,
            }
            
        except Exception as e:
            raise DestinationError(
                f"Failed to load timeseries data: {e}",
            ) from e
    
    def get_schema(self) -> dict[str, Any]:
        """
        Get the current schema from the pipeline.
        
        Returns:
            Schema dictionary.
        """
        if not self._initialized or self._pipeline is None:
            return {}
        
        try:
            schema = self._pipeline.default_schema
            return schema.to_dict()
        except Exception:
            return {}
    
    def get_state(self) -> dict[str, Any]:
        """
        Get the current pipeline state.
        
        Returns:
            State dictionary including last load info.
        """
        if not self._initialized or self._pipeline is None:
            return {"initialized": False}
        
        try:
            return {
                "initialized": True,
                "pipeline_name": self._pipeline.pipeline_name,
                "destination": str(self._pipeline.destination),
                "dataset_name": self._pipeline.dataset_name,
                "first_run": self._pipeline.first_run,
            }
        except Exception as e:
            return {"error": str(e)}
