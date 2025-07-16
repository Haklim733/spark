# Build stage
FROM python:3.12-slim-bookworm AS builder

# Install system dependencies for building
RUN apt-get update && apt-get install -y \
    curl \
    git \
    && rm -rf /var/lib/apt/lists/*

# Install uv
ADD https://astral.sh/uv/install.sh /uv-installer.sh
RUN sh /uv-installer.sh && rm /uv-installer.sh
ENV PATH="/root/.local/bin/:$PATH"

# Set working directory
WORKDIR /opt/dagster/app

# Copy dependency files
COPY pyproject.toml uv.lock ./
RUN uv venv /opt/venv --seed
ENV UV_PROJECT_ENVIRONMENT=/opt/venv
RUN uv sync --frozen
# Runtime stage
FROM python:3.12-slim-bookworm

# Install only runtime dependencies
RUN apt-get update && apt-get install -y \
    libpq5 \
    && rm -rf /var/lib/apt/lists/*

# Copy the virtual environment from builder
COPY --from=builder /opt/venv /opt/venv

# Set working directory
WORKDIR /opt/dagster/app

# Set environment variables
ENV PATH="/opt/venv/bin:$PATH"
ENV PYTHONPATH="${PYTHONPATH}:/opt/dagster/app"

# Expose port
EXPOSE 4000

# Default command
CMD ["python", "-m", "dagster", "api", "grpc", "-h", "0.0.0.0", "-p", "4000", "-m", "src.dagster.definitions"]