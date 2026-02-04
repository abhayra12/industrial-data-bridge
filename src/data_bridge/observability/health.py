"""
Health check endpoint for container orchestration.

Provides HTTP endpoints for:
- Liveness probe (is the process running?)
- Readiness probe (is the service ready to accept traffic?)
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from http.server import HTTPServer, BaseHTTPRequestHandler
import json
import threading
from typing import Any, Callable

import structlog

logger = structlog.get_logger(__name__)


class HealthCheck:
    """
    Health check manager for Data Bridge.
    
    Tracks the health of various components and exposes
    HTTP endpoints for container orchestration.
    """
    
    def __init__(self, port: int = 8080):
        """
        Initialize the health check manager.
        
        Args:
            port: Port to expose health endpoints on.
        """
        self.port = port
        self._server: HTTPServer | None = None
        self._server_thread: threading.Thread | None = None
        self._checks: dict[str, Callable[[], bool]] = {}
        self._last_check_time: datetime | None = None
        self._last_check_results: dict[str, bool] = {}
    
    def register_check(self, name: str, check_fn: Callable[[], bool]) -> None:
        """
        Register a health check function.
        
        Args:
            name: Name of the component.
            check_fn: Function that returns True if healthy.
        """
        self._checks[name] = check_fn
    
    def is_healthy(self) -> bool:
        """Check if all components are healthy."""
        return all(self._run_checks().values())
    
    def is_ready(self) -> bool:
        """Check if service is ready to accept traffic."""
        # Ready if at least core components are healthy
        results = self._run_checks()
        # Must have buffer working
        return results.get("buffer", False)
    
    def _run_checks(self) -> dict[str, bool]:
        """Run all registered health checks."""
        results = {}
        for name, check_fn in self._checks.items():
            try:
                results[name] = check_fn()
            except Exception as e:
                logger.warning(f"Health check failed: {name}", error=str(e))
                results[name] = False
        
        self._last_check_time = datetime.utcnow()
        self._last_check_results = results
        return results
    
    def get_status(self) -> dict[str, Any]:
        """Get detailed health status."""
        results = self._run_checks()
        return {
            "healthy": all(results.values()),
            "ready": self.is_ready(),
            "timestamp": datetime.utcnow().isoformat(),
            "checks": results,
        }
    
    def start_server(self) -> None:
        """Start the health check HTTP server."""
        health_manager = self
        
        class HealthHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                # Suppress default logging
                pass
            
            def do_GET(self) -> None:
                if self.path == "/health":
                    self._handle_health()
                elif self.path == "/health/live":
                    self._handle_liveness()
                elif self.path == "/health/ready":
                    self._handle_readiness()
                else:
                    self.send_error(404)
            
            def _handle_health(self) -> None:
                status = health_manager.get_status()
                code = 200 if status["healthy"] else 503
                self._send_json(status, code)
            
            def _handle_liveness(self) -> None:
                # Always alive if we can respond
                self._send_json({"alive": True}, 200)
            
            def _handle_readiness(self) -> None:
                ready = health_manager.is_ready()
                code = 200 if ready else 503
                self._send_json({"ready": ready}, code)
            
            def _send_json(self, data: dict, code: int) -> None:
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(data).encode())
        
        self._server = HTTPServer(("0.0.0.0", self.port), HealthHandler)
        self._server_thread = threading.Thread(
            target=self._server.serve_forever,
            daemon=True,
        )
        self._server_thread.start()
        logger.info("Health check server started", port=self.port)
    
    def stop_server(self) -> None:
        """Stop the health check HTTP server."""
        if self._server:
            self._server.shutdown()
            self._server = None
        logger.info("Health check server stopped")
