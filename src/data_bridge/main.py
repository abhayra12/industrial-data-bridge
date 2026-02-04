"""
Main entry point for the Data Bridge application.

Provides CLI commands for running the edge connector,
managing configuration, and performing diagnostics.
"""

from __future__ import annotations

import asyncio
import signal
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

import click
import structlog
from rich.console import Console
from rich.table import Table

from data_bridge import __version__
from data_bridge.core.config import Settings
from data_bridge.core.exceptions import DataBridgeError

console = Console()
logger = structlog.get_logger(__name__)


def configure_logging(level: str, format: str) -> None:
    """Configure structured logging."""
    import logging
    
    # Set log level
    log_level = getattr(logging, level.upper(), logging.INFO)
    
    # Configure structlog
    if format == "json":
        renderer = structlog.processors.JSONRenderer()
    else:
        renderer = structlog.dev.ConsoleRenderer(colors=True)
    
    structlog.configure(
        processors=[
            structlog.stdlib.filter_by_level,
            structlog.stdlib.add_logger_name,
            structlog.stdlib.add_log_level,
            structlog.stdlib.PositionalArgumentsFormatter(),
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.UnicodeDecoder(),
            renderer,
        ],
        wrapper_class=structlog.stdlib.BoundLogger,
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )
    
    # Configure root logger
    logging.basicConfig(
        format="%(message)s",
        stream=sys.stdout,
        level=log_level,
    )


@click.group()
@click.version_option(version=__version__, prog_name="data-bridge")
def cli() -> None:
    """
    Secure Industrial Data Bridge
    
    Extract OPC UA data from manufacturing plants and deliver
    it to cloud AI/ML platforms through a secure edge-to-cloud pipeline.
    """
    pass


@cli.command()
@click.option(
    "--config", "-c",
    type=click.Path(exists=True),
    help="Path to configuration file",
)
@click.option(
    "--dry-run",
    is_flag=True,
    help="Validate configuration without starting",
)
def run(config: str | None, dry_run: bool) -> None:
    """Start the Data Bridge edge connector."""
    try:
        # Load configuration
        settings = Settings.from_yaml_or_defaults(config)
        
        # Configure logging
        configure_logging(
            level=settings.data_bridge.logging.level,
            format=settings.data_bridge.logging.format,
        )
        
        logger.info(
            "Starting Data Bridge",
            version=__version__,
            name=settings.data_bridge.name,
        )
        
        if dry_run:
            console.print("[green]✓[/green] Configuration is valid")
            _print_config_summary(settings)
            return
        
        # Run the main loop
        asyncio.run(run_bridge(settings))
        
    except DataBridgeError as e:
        console.print(f"[red]Error:[/red] {e}")
        sys.exit(1)
    except KeyboardInterrupt:
        console.print("\n[yellow]Shutting down...[/yellow]")
        sys.exit(0)
    except Exception as e:
        console.print(f"[red]Unexpected error:[/red] {e}")
        logger.exception("Unexpected error", error=str(e))
        sys.exit(1)


async def run_bridge(settings: Settings) -> None:
    """Main async loop for the data bridge."""
    from data_bridge.connectors.opcua_connector import OPCUAConnector
    from data_bridge.connectors.mqtt_publisher import MQTTPublisher
    from data_bridge.buffer.sqlite_buffer import SQLiteBuffer
    from data_bridge.security.audit import FileAuditLogger, NullAuditLogger
    from data_bridge.security.anonymizer import DataAnonymizer
    
    # Initialize components
    components: dict[str, Any] = {}
    stop_event = asyncio.Event()
    
    # Handle shutdown signals
    def signal_handler():
        logger.info("Received shutdown signal")
        stop_event.set()
    
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, signal_handler)
    
    try:
        # Initialize audit logger
        if settings.data_bridge.audit.enabled:
            audit_logger = FileAuditLogger(
                log_path=settings.data_bridge.audit.log_path,
                signing_key=settings.data_bridge.audit.signing_key,
                sign_logs=settings.data_bridge.audit.sign_logs,
            )
            await audit_logger.log_security_event(
                "STARTUP",
                datetime.utcnow(),
                {"version": __version__},
            )
        else:
            audit_logger = NullAuditLogger()
        components["audit"] = audit_logger
        
        # Initialize buffer
        buffer = SQLiteBuffer(settings.buffer)
        await buffer.initialize()
        components["buffer"] = buffer
        
        # Initialize anonymizer
        anonymizer = DataAnonymizer(settings.anonymization)
        components["anonymizer"] = anonymizer
        
        # Initialize OPC UA connector (if configured)
        opcua_connector = None
        if settings.opcua:
            opcua_connector = OPCUAConnector(settings.opcua)
            await opcua_connector.connect()
            await opcua_connector.subscribe()
            components["opcua"] = opcua_connector
            
            await audit_logger.log_connection(
                settings.opcua.server_url,
                "connect",
                datetime.utcnow(),
                True,
            )
        
        # Initialize MQTT publisher (if configured)
        mqtt_publisher = None
        if settings.mqtt:
            mqtt_publisher = MQTTPublisher(settings.mqtt)
            await mqtt_publisher.connect()
            await mqtt_publisher.publish_birth()
            components["mqtt"] = mqtt_publisher
            
            await audit_logger.log_connection(
                settings.mqtt.broker.url,
                "connect",
                datetime.utcnow(),
                True,
            )
        
        logger.info("All components initialized, starting main loop")
        
        # Main data flow loop
        while not stop_event.is_set():
            try:
                # Read data from OPC UA
                if opcua_connector:
                    data_points = await opcua_connector.read_values()
                    
                    if data_points:
                        # Log the read operation
                        await audit_logger.log_read(
                            [dp.node_id for dp in data_points],
                            datetime.utcnow(),
                            True,
                        )
                        
                        # Anonymize if enabled
                        if anonymizer.enabled:
                            data_points = anonymizer.anonymize_batch(data_points)
                        
                        # Write to buffer
                        await buffer.write(data_points)
                
                # Forward buffered data
                if mqtt_publisher and mqtt_publisher.is_connected:
                    batch = await buffer.read_pending(
                        batch_size=settings.buffer.forward.batch_size
                    )
                    
                    if not batch.is_empty:
                        success = await mqtt_publisher.publish(batch.data_points)
                        
                        if success:
                            await buffer.mark_sent(batch.id)
                            await audit_logger.log_publish(
                                batch.size,
                                settings.mqtt.broker.url if settings.mqtt else "unknown",
                                datetime.utcnow(),
                                True,
                            )
                
                # Wait before next iteration
                await asyncio.sleep(settings.buffer.forward.interval_ms / 1000)
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("Error in main loop", error=str(e))
                await audit_logger.log_error("main_loop", e, datetime.utcnow())
                await asyncio.sleep(1)
        
    finally:
        # Cleanup
        logger.info("Cleaning up components")
        
        if "mqtt" in components:
            await components["mqtt"].disconnect()
        
        if "opcua" in components:
            await components["opcua"].disconnect()
        
        if "buffer" in components:
            await components["buffer"].close()
        
        if "audit" in components and hasattr(components["audit"], "log_security_event"):
            await components["audit"].log_security_event(
                "SHUTDOWN",
                datetime.utcnow(),
            )
        
        logger.info("Data Bridge stopped")


@cli.command()
@click.option(
    "--config", "-c",
    type=click.Path(exists=True),
    help="Path to configuration file",
)
def validate(config: str | None) -> None:
    """Validate configuration file."""
    try:
        settings = Settings.from_yaml_or_defaults(config)
        console.print("[green]✓[/green] Configuration is valid")
        _print_config_summary(settings)
    except Exception as e:
        console.print(f"[red]✗[/red] Configuration error: {e}")
        sys.exit(1)


@cli.command()
@click.option(
    "--config", "-c",
    type=click.Path(exists=True),
    help="Path to configuration file",
)
def status(config: str | None) -> None:
    """Show buffer and connection status."""
    try:
        settings = Settings.from_yaml_or_defaults(config)
        
        # Check buffer
        asyncio.run(_show_status(settings))
        
    except Exception as e:
        console.print(f"[red]Error:[/red] {e}")
        sys.exit(1)


async def _show_status(settings: Settings) -> None:
    """Show status asynchronously."""
    from data_bridge.buffer.sqlite_buffer import SQLiteBuffer
    
    table = Table(title="Data Bridge Status")
    table.add_column("Component", style="cyan")
    table.add_column("Status", style="green")
    table.add_column("Details")
    
    # Buffer status
    buffer = SQLiteBuffer(settings.buffer)
    try:
        await buffer.initialize()
        stats = await buffer.get_stats()
        table.add_row(
            "Buffer",
            "✓ Active",
            f"Pending: {stats['pending_count']}, Size: {stats['size_mb']} MB",
        )
        await buffer.close()
    except Exception as e:
        table.add_row("Buffer", "✗ Error", str(e))
    
    # OPC UA status
    if settings.opcua:
        table.add_row(
            "OPC UA",
            "Configured",
            settings.opcua.server_url,
        )
    else:
        table.add_row("OPC UA", "Not configured", "")
    
    # MQTT status
    if settings.mqtt:
        table.add_row(
            "MQTT",
            "Configured",
            settings.mqtt.broker.url,
        )
    else:
        table.add_row("MQTT", "Not configured", "")
    
    console.print(table)


@cli.command()
@click.argument("server_url")
@click.option("--timeout", "-t", default=10, help="Connection timeout in seconds")
def discover(server_url: str, timeout: int) -> None:
    """Discover OPC UA nodes on a server."""
    console.print(f"Discovering nodes on {server_url}...")
    asyncio.run(_discover_nodes(server_url, timeout))


async def _discover_nodes(server_url: str, timeout: int) -> None:
    """Discover OPC UA nodes asynchronously."""
    from asyncua import Client
    
    try:
        client = Client(url=server_url, timeout=timeout)
        await client.connect()
        
        console.print("[green]✓[/green] Connected to server")
        
        # Browse root node
        root = client.nodes.objects
        children = await root.get_children()
        
        table = Table(title="OPC UA Nodes")
        table.add_column("Node ID", style="cyan")
        table.add_column("Name")
        table.add_column("Type")
        
        for child in children[:50]:  # Limit to 50 nodes
            try:
                name = await child.read_browse_name()
                node_class = await child.read_node_class()
                table.add_row(
                    child.nodeid.to_string(),
                    name.Name,
                    str(node_class),
                )
            except Exception:
                pass
        
        console.print(table)
        
        await client.disconnect()
        
    except Exception as e:
        console.print(f"[red]Error:[/red] {e}")


@cli.command()
@click.argument("log_path", type=click.Path(exists=True))
@click.option("--key", "-k", envvar="AUDIT_SIGNING_KEY", help="Signing key")
def verify_audit(log_path: str, key: str | None) -> None:
    """Verify integrity of audit log."""
    from data_bridge.security.audit import FileAuditLogger
    
    if not key:
        console.print("[yellow]Warning:[/yellow] No signing key provided, skipping signature verification")
        return
    
    is_valid, errors = FileAuditLogger.verify_log_integrity(log_path, key)
    
    if is_valid:
        console.print("[green]✓[/green] Audit log integrity verified")
    else:
        console.print("[red]✗[/red] Audit log integrity check failed:")
        for error in errors:
            console.print(f"  - {error}")
        sys.exit(1)


def _print_config_summary(settings: Settings) -> None:
    """Print configuration summary."""
    table = Table(title="Configuration Summary")
    table.add_column("Setting", style="cyan")
    table.add_column("Value")
    
    table.add_row("Name", settings.data_bridge.name)
    table.add_row("Log Level", settings.data_bridge.logging.level)
    table.add_row("Audit Enabled", str(settings.data_bridge.audit.enabled))
    
    if settings.opcua:
        table.add_row("OPC UA Server", settings.opcua.server_url)
        table.add_row("OPC UA Security", settings.opcua.security_mode)
        table.add_row("OPC UA Nodes", str(len(settings.opcua.nodes)))
    
    if settings.mqtt:
        table.add_row("MQTT Broker", settings.mqtt.broker.url)
        table.add_row("Sparkplug Enabled", str(settings.mqtt.sparkplug.enabled))
    
    table.add_row("Buffer Type", settings.buffer.type)
    table.add_row("Anonymization", str(settings.anonymization.enabled))
    
    console.print(table)


if __name__ == "__main__":
    cli()
