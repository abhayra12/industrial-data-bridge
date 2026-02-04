"""
OPC UA Simulator for testing.

Provides a simple OPC UA server with simulated industrial data
for development and testing without access to real PLCs.

Usage:
    python -m data_bridge.tools.opcua_simulator
"""

from __future__ import annotations

import asyncio
import math
import random
from datetime import datetime

from asyncua import Server, ua
import structlog

logger = structlog.get_logger(__name__)


async def run_simulator() -> None:
    """Run the OPC UA simulator server."""
    
    # Create server
    server = Server()
    await server.init()
    
    # Configure endpoint
    server.set_endpoint("opc.tcp://0.0.0.0:4840/freeopcua/server/")
    server.set_server_name("Data Bridge OPC UA Simulator")
    
    # Set up namespace
    uri = "http://databridge.example.com"
    idx = await server.register_namespace(uri)
    
    # Create folder structure
    objects = server.nodes.objects
    
    # Create Kiln folder
    kiln_folder = await objects.add_folder(idx, "Kiln")
    
    # Create simulated variables
    kiln_temp = await kiln_folder.add_variable(
        idx, "Temperature", 850.0, ua.VariantType.Double
    )
    await kiln_temp.set_writable(False)  # Read-only!
    
    kiln_rotation = await kiln_folder.add_variable(
        idx, "RotationSpeed", 2.5, ua.VariantType.Double
    )
    await kiln_rotation.set_writable(False)
    
    fuel_flow = await kiln_folder.add_variable(
        idx, "FuelFlowRate", 150.0, ua.VariantType.Double
    )
    await fuel_flow.set_writable(False)
    
    exhaust_temp = await kiln_folder.add_variable(
        idx, "ExhaustGasTemp", 320.0, ua.VariantType.Double
    )
    await exhaust_temp.set_writable(False)
    
    # Create Pump folder
    pump_folder = await objects.add_folder(idx, "Pump")
    
    pump_pressure = await pump_folder.add_variable(
        idx, "Pressure", 4.5, ua.VariantType.Double
    )
    await pump_pressure.set_writable(False)
    
    pump_flow = await pump_folder.add_variable(
        idx, "FlowRate", 120.0, ua.VariantType.Double
    )
    await pump_flow.set_writable(False)
    
    pump_status = await pump_folder.add_variable(
        idx, "Status", True, ua.VariantType.Boolean
    )
    await pump_status.set_writable(False)
    
    # Create Conveyor folder
    conveyor_folder = await objects.add_folder(idx, "Conveyor")
    
    conveyor_speed = await conveyor_folder.add_variable(
        idx, "Speed", 1.5, ua.VariantType.Double
    )
    await conveyor_speed.set_writable(False)
    
    conveyor_load = await conveyor_folder.add_variable(
        idx, "Load", 75.0, ua.VariantType.Double
    )
    await conveyor_load.set_writable(False)
    
    logger.info(
        "OPC UA Simulator started",
        endpoint="opc.tcp://0.0.0.0:4840/freeopcua/server/",
    )
    
    print("\n" + "="*60)
    print("OPC UA Simulator Running")
    print("="*60)
    print(f"Endpoint: opc.tcp://localhost:4840/freeopcua/server/")
    print(f"Namespace: {uri}")
    print(f"Namespace Index: {idx}")
    print("\nAvailable Nodes:")
    print(f"  - ns={idx};s=Kiln.Temperature")
    print(f"  - ns={idx};s=Kiln.RotationSpeed")
    print(f"  - ns={idx};s=Kiln.FuelFlowRate")
    print(f"  - ns={idx};s=Kiln.ExhaustGasTemp")
    print(f"  - ns={idx};s=Pump.Pressure")
    print(f"  - ns={idx};s=Pump.FlowRate")
    print(f"  - ns={idx};s=Pump.Status")
    print(f"  - ns={idx};s=Conveyor.Speed")
    print(f"  - ns={idx};s=Conveyor.Load")
    print("="*60 + "\n")
    
    async with server:
        t = 0
        while True:
            t += 1
            
            # Simulate kiln temperature (oscillates around 850°C)
            temp = 850 + 30 * math.sin(t * 0.1) + random.gauss(0, 5)
            await kiln_temp.write_value(temp)
            
            # Simulate rotation speed (fairly stable)
            rotation = 2.5 + random.gauss(0, 0.05)
            await kiln_rotation.write_value(max(0, rotation))
            
            # Simulate fuel flow (correlated with temperature)
            fuel = 150 + 10 * math.sin(t * 0.1 + 0.5) + random.gauss(0, 3)
            await fuel_flow.write_value(max(0, fuel))
            
            # Simulate exhaust temperature
            exhaust = 320 + 15 * math.sin(t * 0.08) + random.gauss(0, 3)
            await exhaust_temp.write_value(exhaust)
            
            # Simulate pump pressure
            pressure = 4.5 + 0.3 * math.sin(t * 0.2) + random.gauss(0, 0.1)
            await pump_pressure.write_value(max(0, pressure))
            
            # Simulate pump flow
            flow = 120 + 10 * math.sin(t * 0.15) + random.gauss(0, 2)
            await pump_flow.write_value(max(0, flow))
            
            # Pump status (occasionally false to simulate issues)
            status = random.random() > 0.01
            await pump_status.write_value(status)
            
            # Simulate conveyor
            speed = 1.5 + 0.2 * math.sin(t * 0.05) + random.gauss(0, 0.02)
            await conveyor_speed.write_value(max(0, speed))
            
            load = 75 + 15 * math.sin(t * 0.03) + random.gauss(0, 3)
            await conveyor_load.write_value(max(0, min(100, load)))
            
            await asyncio.sleep(1)


if __name__ == "__main__":
    try:
        asyncio.run(run_simulator())
    except KeyboardInterrupt:
        print("\nSimulator stopped")
