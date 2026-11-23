FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Install python dependencies with cpu-only torch for efficiency
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir --extra-index-url https://download.pytorch.org/whl/cpu -r requirements.txt

# Copy proto stubs and application code
COPY proto /app/proto
COPY app /app/app

# Set python path so app and proto can be resolved
ENV PYTHONPATH=/app:/app/proto

# Expose REST and gRPC ports
EXPOSE 8001 50051

# Healthcheck checking /ready endpoint
HEALTHCHECK --interval=5s --timeout=5s --start-period=30s --retries=10 \
    CMD curl -f http://localhost:8001/ready || exit 1

CMD ["python", "-m", "app.main"]
