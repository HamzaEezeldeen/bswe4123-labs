FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# unprivileged user; /app/data is the only directory it can write to (named volume)
RUN groupadd --gid 10001 app \
 && useradd --uid 10001 --gid app --no-create-home --shell /usr/sbin/nologin app \
 && mkdir -p /app/data \
 && chown app:app /app/data

# dependency layer: rebuilt only when requirements.txt changes
COPY requirements.txt .
RUN pip install -r requirements.txt

# source layers (change often, cheap to rebuild)
COPY --from=shared . .
COPY . .

USER app
CMD ["python", "-m", "uvicorn", "scheduler_service:app", "--host", "0.0.0.0", "--port", "8000", "--log-level", "warning"]
