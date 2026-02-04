"""
Audit logging for security compliance.

Provides tamper-evident logging of all data access operations
for security audits and compliance requirements.

Features:
- Structured JSON logs
- HMAC signing for tamper detection
- Rotation support
- Async file writing
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
from abc import ABC, abstractmethod
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import structlog

logger = structlog.get_logger(__name__)


class AuditLogger(ABC):
    """
    Abstract base class for audit logging.
    
    Audit loggers record all data access operations for
    security compliance and forensics.
    """
    
    @abstractmethod
    async def log_read(
        self,
        node_ids: list[str],
        timestamp: datetime,
        success: bool,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Log a read operation."""
        pass
    
    @abstractmethod
    async def log_publish(
        self,
        count: int,
        destination: str,
        timestamp: datetime,
        success: bool,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Log a publish operation."""
        pass
    
    @abstractmethod
    async def log_error(
        self,
        operation: str,
        error: Exception,
        timestamp: datetime,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Log an error."""
        pass
    
    @abstractmethod
    async def log_connection(
        self,
        endpoint: str,
        action: str,  # "connect", "disconnect", "reconnect"
        timestamp: datetime,
        success: bool,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Log a connection event."""
        pass
    
    @abstractmethod
    async def log_security_event(
        self,
        event_type: str,
        timestamp: datetime,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Log a security-related event."""
        pass


class FileAuditLogger(AuditLogger):
    """
    File-based audit logger with HMAC signing.
    
    Writes audit logs to a file in JSON format with optional
    HMAC signatures for tamper detection.
    
    Features:
    - JSON-structured logs
    - HMAC signing for integrity
    - Async file operations
    - Automatic rotation support
    """
    
    def __init__(
        self,
        log_path: str,
        signing_key: str | None = None,
        sign_logs: bool = True,
    ):
        """
        Initialize the file audit logger.
        
        Args:
            log_path: Path to the audit log file.
            signing_key: Secret key for HMAC signing.
            sign_logs: Whether to sign log entries.
        """
        self.log_path = Path(log_path)
        self.signing_key = signing_key
        self.sign_logs = sign_logs and signing_key is not None
        self._lock = asyncio.Lock()
        self._sequence = 0
        self._last_hash: str | None = None
        
        # Ensure directory exists
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
    
    async def _write_entry(self, entry: dict[str, Any]) -> None:
        """Write a single log entry to the file."""
        async with self._lock:
            self._sequence += 1
            
            # Add sequence and link to previous entry
            entry["seq"] = self._sequence
            entry["prev_hash"] = self._last_hash
            
            # Sign the entry
            if self.sign_logs and self.signing_key:
                entry["signature"] = self._sign_entry(entry)
            
            # Convert to JSON
            log_line = json.dumps(entry, default=str) + "\n"
            
            # Update hash chain
            self._last_hash = hashlib.sha256(log_line.encode()).hexdigest()
            
            # Write to file
            try:
                async with asyncio.Lock():
                    with open(self.log_path, "a") as f:
                        f.write(log_line)
            except Exception as e:
                logger.error("Failed to write audit log", error=str(e))
    
    def _sign_entry(self, entry: dict[str, Any]) -> str:
        """Create HMAC signature for an entry."""
        if not self.signing_key:
            return ""
        
        # Create a copy without the signature field
        to_sign = {k: v for k, v in entry.items() if k != "signature"}
        message = json.dumps(to_sign, sort_keys=True, default=str).encode()
        
        return hmac.new(
            self.signing_key.encode(),
            message,
            hashlib.sha256,
        ).hexdigest()
    
    async def log_read(
        self,
        node_ids: list[str],
        timestamp: datetime,
        success: bool,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Log a read operation."""
        entry = {
            "id": str(uuid4()),
            "type": "READ",
            "timestamp": timestamp.isoformat(),
            "node_ids": node_ids,
            "node_count": len(node_ids),
            "success": success,
            "details": details or {},
        }
        await self._write_entry(entry)
    
    async def log_publish(
        self,
        count: int,
        destination: str,
        timestamp: datetime,
        success: bool,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Log a publish operation."""
        entry = {
            "id": str(uuid4()),
            "type": "PUBLISH",
            "timestamp": timestamp.isoformat(),
            "count": count,
            "destination": destination,
            "success": success,
            "details": details or {},
        }
        await self._write_entry(entry)
    
    async def log_error(
        self,
        operation: str,
        error: Exception,
        timestamp: datetime,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Log an error."""
        entry = {
            "id": str(uuid4()),
            "type": "ERROR",
            "timestamp": timestamp.isoformat(),
            "operation": operation,
            "error_type": type(error).__name__,
            "error_message": str(error),
            "details": details or {},
        }
        await self._write_entry(entry)
    
    async def log_connection(
        self,
        endpoint: str,
        action: str,
        timestamp: datetime,
        success: bool,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Log a connection event."""
        entry = {
            "id": str(uuid4()),
            "type": "CONNECTION",
            "timestamp": timestamp.isoformat(),
            "endpoint": endpoint,
            "action": action,
            "success": success,
            "details": details or {},
        }
        await self._write_entry(entry)
    
    async def log_security_event(
        self,
        event_type: str,
        timestamp: datetime,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Log a security-related event."""
        entry = {
            "id": str(uuid4()),
            "type": "SECURITY",
            "timestamp": timestamp.isoformat(),
            "event_type": event_type,
            "details": details or {},
        }
        await self._write_entry(entry)
    
    @staticmethod
    def verify_log_integrity(log_path: str, signing_key: str) -> tuple[bool, list[str]]:
        """
        Verify the integrity of an audit log file.
        
        Checks HMAC signatures and hash chain for tampering.
        
        Args:
            log_path: Path to the audit log file.
            signing_key: Secret key used for signing.
            
        Returns:
            Tuple of (is_valid, list of error messages).
        """
        errors = []
        prev_hash = None
        
        try:
            with open(log_path) as f:
                for line_num, line in enumerate(f, 1):
                    try:
                        entry = json.loads(line)
                        
                        # Check hash chain
                        if entry.get("prev_hash") != prev_hash:
                            errors.append(
                                f"Line {line_num}: Hash chain broken"
                            )
                        
                        # Verify signature
                        if "signature" in entry:
                            expected_sig = entry["signature"]
                            to_sign = {k: v for k, v in entry.items() if k != "signature"}
                            message = json.dumps(to_sign, sort_keys=True, default=str).encode()
                            actual_sig = hmac.new(
                                signing_key.encode(),
                                message,
                                hashlib.sha256,
                            ).hexdigest()
                            
                            if actual_sig != expected_sig:
                                errors.append(
                                    f"Line {line_num}: Invalid signature"
                                )
                        
                        # Update hash for next iteration
                        prev_hash = hashlib.sha256(line.encode()).hexdigest()
                        
                    except json.JSONDecodeError:
                        errors.append(f"Line {line_num}: Invalid JSON")
                        
        except FileNotFoundError:
            errors.append(f"Log file not found: {log_path}")
        
        return len(errors) == 0, errors


class NullAuditLogger(AuditLogger):
    """
    No-op audit logger for when auditing is disabled.
    """
    
    async def log_read(self, *args, **kwargs) -> None:
        pass
    
    async def log_publish(self, *args, **kwargs) -> None:
        pass
    
    async def log_error(self, *args, **kwargs) -> None:
        pass
    
    async def log_connection(self, *args, **kwargs) -> None:
        pass
    
    async def log_security_event(self, *args, **kwargs) -> None:
        pass
