# Build stage
FROM python:3.11-slim as builder

WORKDIR /app

# Install build dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

# Install uv for fast package installation
RUN pip install uv

# Copy project files
COPY pyproject.toml ./
COPY src/ ./src/

# Create virtual environment and install dependencies
RUN uv venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"
RUN uv pip install -e .

# Runtime stage
FROM python:3.11-slim as runtime

WORKDIR /app

# Create non-root user for security
RUN groupadd -r databridge && useradd -r -g databridge databridge

# Copy virtual environment from builder
COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

# Copy application code
COPY --from=builder /app/src ./src

# Create directories for data and logs
RUN mkdir -p /data /var/log/data-bridge /config \
    && chown -R databridge:databridge /data /var/log/data-bridge /config

# Switch to non-root user
USER databridge

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:8080/health || exit 1

# Environment variables
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    DATA_BRIDGE_CONFIG=/config/config.yaml

# Expose ports
# 8080 - Health check
# 9090 - Prometheus metrics
EXPOSE 8080 9090

# Default command
ENTRYPOINT ["data-bridge"]
CMD ["run", "--config", "/config/config.yaml"]
