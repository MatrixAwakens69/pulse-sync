FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app
COPY pyproject.toml .
COPY src ./src
COPY migrations ./migrations
RUN pip install --no-cache-dir -e .

EXPOSE 8000
CMD ["python", "-m", "uvicorn", "pulsesync.main:app", "--host", "0.0.0.0", "--port", "8000"]
