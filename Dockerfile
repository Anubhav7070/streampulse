# One image, four services: the command decides which one runs.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src ./src
COPY scripts ./scripts

# Never run as root inside the container.
RUN useradd --create-home --uid 10001 app
USER app

EXPOSE 8000 8080
CMD ["uvicorn", "streampulse.api:app", "--host", "0.0.0.0", "--port", "8080"]
