"""
Secure Industrial Data Bridge

A security-first edge-to-cloud data pipeline for extracting OPC UA data
from manufacturing plants and delivering it to AI/ML platforms.
"""

__version__ = "0.1.0"
__author__ = "Data Bridge Team"

from data_bridge.core.config import Settings

__all__ = ["Settings", "__version__"]
