FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install ".[stream,postgres]"

# Bake the trained model into the image: containers start instantly, and every
# container built from the same commit serves the same reproducible model.
RUN petosvahti train

# state/: feature-store snapshot (PETOSVAHTI_STATE_PATH); data/: local SQLite audit log.
RUN useradd --create-home --uid 10001 app && mkdir -p /app/state /app/data && chown -R app /app
USER app

EXPOSE 8000
HEALTHCHECK --interval=10s --timeout=3s --start-period=20s \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/health')"

CMD ["petosvahti", "serve", "--host", "0.0.0.0", "--port", "8000"]
