FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Install dependencies first for better layer caching.
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# Application code and callable samples.
COPY app /app/app
COPY examples /app/examples

EXPOSE 8000

# Default command runs the drill console/API (layer-1 + engine).
# The storage-sim service overrides this command in docker-compose.yml.
CMD ["uvicorn", "app.drill.main:app", "--host", "0.0.0.0", "--port", "8000"]
