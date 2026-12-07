# Imagen del pipeline de Ecobici: Python 3.12 + Java 17 (Spark) + dependencias de uv.lock

# ---- uv: la MISMA versión que en la Mac ----
FROM ghcr.io/astral-sh/uv:0.13.7 AS uv

# ---- Imagen final ----
# bookworm (Debian 12) y no la default (trixie, Debian 13): trixie ya no trae Java 17
FROM python:3.12-slim-bookworm

# Java 17 para Spark + procps (el comando `ps`, que usan los scripts de arranque de Spark)
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

# Trae solo el binario de uv desde su imagen oficial
COPY --from=uv /uv /uvx /bin/

WORKDIR /app

# uv: usa el Python de la imagen (no descargues otro) y precompila los .pyc
ENV UV_PYTHON_DOWNLOADS=never \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

# 1) Dependencias: esta capa se reutiliza mientras uv.lock no cambie
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project

# 2) Código del proyecto (cambia seguido; va después para no reinstalar todo)
COPY . .
RUN uv sync --frozen

# Los programas del .venv primero; rutas de datos y de Dagster dentro del contenedor
ENV PATH="/app/.venv/bin:$PATH" \
    ECOBICI_DATA_DIR=/app/data \
    DAGSTER_HOME=/app/.dagster
RUN mkdir -p /app/data /app/.dagster

EXPOSE 3000 8501

# Por defecto, el contenedor levanta Dagster (UI en el puerto 3000)
CMD ["dagster", "dev", "-h", "0.0.0.0", "-p", "3000", "-m", "ecobici.orchestration.definitions"]