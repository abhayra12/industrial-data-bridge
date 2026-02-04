# Secure Industrial Data Bridge

A security-first edge-to-cloud data pipeline for extracting OPC UA data from manufacturing plants (cement, refineries, oil & gas) and delivering it to AI/ML platforms.

## 🎯 Problem Solved

Manufacturing data lives in SCADA systems behind firewalls and air gaps. Clients are reluctant to share this data due to:
- **Security concerns**: Fear of exposing OT networks to cyber threats
- **IP sovereignty**: Process data reveals proprietary manufacturing secrets
- **Liability**: Risk of accidental control commands

This solution addresses these concerns with a **Three-Tier Architecture**:

```
┌─────────────────────────────────────────────────────────────────┐
│  OT NETWORK (Plant Floor)                                       │
│  ┌──────┐  ┌──────┐  ┌──────┐                                  │
│  │ PLC  │  │SCADA │  │ DCS  │                                  │
│  └──┬───┘  └──┬───┘  └──┬───┘                                  │
│     └─────────┼─────────┘                                       │
│               │ READ-ONLY                                       │
│       ┌───────▼───────┐                                        │
│       │  DATA BRIDGE  │  ◄── This Project                      │
│       │ (Edge Gateway)│      - OPC UA Client (read-only)       │
│       └───────┬───────┘      - Local buffer (SQLite)           │
└───────────────┼─────────────────────────────────────────────────┘
                │ OUTBOUND ONLY (no inbound connections)
                ▼
┌───────────────────────────────────────────────────────────────┐
│  DMZ                                                           │
│       ┌───────────────┐                                       │
│       │  MQTT Broker  │  ◄── Sparkplug B, TLS 1.3, mTLS       │
│       └───────┬───────┘                                       │
└───────────────┼───────────────────────────────────────────────┘
                │ OUTBOUND ONLY
                ▼
┌───────────────────────────────────────────────────────────────┐
│  IT/CLOUD                                                      │
│       ┌───────────────┐     ┌───────────────┐                 │
│       │ dlt Pipeline  │────▶│  Data Lake    │                 │
│       └───────┬───────┘     └───────────────┘                 │
│               │                                                │
│       ┌───────▼───────┐     ┌───────────────┐                 │
│       │  TimescaleDB  │────▶│   ML/AI       │                 │
│       └───────────────┘     └───────────────┘                 │
└───────────────────────────────────────────────────────────────┘
```

## 🔐 Security Features

| Concern | Solution |
|---------|----------|
| Network Hopping | Dual NICs, outbound-only connections |
| Data Theft | Edge-side anonymization, tag mapping |
| Malware | Hardened Docker, read-only filesystem |
| Accidental Control | Read-only OPC UA credentials |
| Audit Trail | Cryptographically signed JSON logs |

## 🚀 Quick Start

### Prerequisites

- Python 3.11+
- Docker (for deployment)
- Access to OPC UA server (SCADA/PLC)

### Installation

```bash
# Clone the repository
git clone https://github.com/your-org/data-bridge.git
cd data-bridge

# Install with uv (recommended)
uv sync

# Or with pip
pip install -e ".[dev]"
```

### Configuration

```bash
# Copy example config
cp config/config.example.yaml config/config.yaml

# Edit with your OPC UA server details
vim config/config.yaml
```

### Run

```bash
# Start the edge connector
data-bridge run --config config/config.yaml

# Or with Docker
docker-compose up -d
```

## 📦 Components

### Edge Connector (`src/data_bridge/connectors/`)
- **OPC UA Client**: Read-only subscriptions using `asyncua`
- **MQTT Publisher**: Sparkplug B payloads via `paho-mqtt`

### Store & Forward (`src/data_bridge/buffer/`)
- SQLite-based local buffer for network resilience
- Survives restarts, handles 7+ day outages

### Data Pipeline (`src/data_bridge/pipeline/`)
- **dlt sources**: OPC UA and MQTT sources
- **Schema evolution**: Handles tag renames automatically
- **Destinations**: PostgreSQL, BigQuery, Snowflake, DuckDB

### Unified Namespace (`src/data_bridge/uns/`)
- ISA-95 hierarchical topic structure
- Sparkplug B birth/death certificates

### Security (`src/data_bridge/security/`)
- Structured audit logging
- Certificate management
- Data anonymization

## 🏭 Unified Namespace (UNS) Topic Structure

Following ISA-95 hierarchy with Sparkplug B:

```
spBv1.0/{group_id}/DDATA/{edge_node_id}/{device_id}

Example:
spBv1.0/CementPlant/DDATA/Kiln-Line-1/RotaryKiln-001
```

## 🔧 Development

```bash
# Run tests
pytest

# Lint & format
ruff check src tests
ruff format src tests

# Type checking
mypy src
```

## 📄 License

MIT License - See [LICENSE](LICENSE) for details.
