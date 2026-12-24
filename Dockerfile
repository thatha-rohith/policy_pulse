FROM python:3.11-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

COPY pyproject.toml requirements.txt README.md ./
COPY src ./src
COPY config ./config
COPY data ./data
COPY scripts ./scripts

RUN pip install --no-cache-dir --prefer-binary -e . \
    && python -m pipeline run-all

EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/api/health')"

CMD ["python", "-m", "pipeline", "serve", "--host", "0.0.0.0", "--port", "8080", "--no-browser"]
