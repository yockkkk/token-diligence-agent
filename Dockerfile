# Token Diligence Agent — production image
# Works on Hugging Face Spaces (Docker SDK, port 7860) and Render (PORT injected).
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HOST=0.0.0.0 \
    PORT=7860

WORKDIR /app

# Runtime deps only (pytest lines filtered out of requirements.txt)
COPY requirements.txt .
RUN grep -v -i '^pytest' requirements.txt > /tmp/requirements-prod.txt \
    && pip install --no-cache-dir -r /tmp/requirements-prod.txt

COPY app ./app
COPY static ./static

# Run as non-root (Hugging Face Spaces expects uid 1000)
RUN useradd -m -u 1000 appuser && chown -R appuser:appuser /app
USER appuser

EXPOSE 7860

# app.main reads HOST/PORT from env via app.config.Settings
CMD ["python", "-m", "app.main"]
