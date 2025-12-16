# ============================================================================
# FinStreamX Dockerfile
# Multi-stage build for production deployment
# ============================================================================

# Stage 1: Builder
FROM python:3.11-slim as builder

WORKDIR /app

# Install build dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies
COPY requirements.txt .
RUN pip install --user --no-cache-dir -r requirements.txt

# Stage 2: Runtime
FROM python:3.11-slim as runtime

WORKDIR /app

# Install runtime dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copy Python packages from builder
COPY --from=builder /root/.local /root/.local
ENV PATH=/root/.local/bin:$PATH

# Copy application code
COPY src/ ./src/
COPY dags/ ./dags/
COPY data/reference/ ./data/reference/

# Create data directories
RUN mkdir -p data/raw data/clean data/analytics

# Set environment variables
ENV PYTHONPATH=/app
ENV PYTHONUNBUFFERED=1

# Default command
CMD ["python", "-m", "src.producers.transaction_producer", "--rate", "10", "--duration", "60"]


# ============================================================================
# Alternative targets for specific services
# ============================================================================

# Target: Producer
FROM runtime as producer
CMD ["python", "-m", "src.producers.transaction_producer"]

# Target: Consumer  
FROM runtime as consumer
CMD ["python", "-m", "src.consumers.transaction_consumer"]

# Target: Transformer (batch job)
FROM runtime as transformer
CMD ["python", "-c", "from src.transformers import BronzeToSilverTransformer, SilverToGoldTransformer; BronzeToSilverTransformer().transform(); SilverToGoldTransformer().transform()"]
