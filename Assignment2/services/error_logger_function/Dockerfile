# Build context: services/
FROM python:3.12-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PORT=8080

COPY error_logger_function/requirements.txt requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

RUN useradd --create-home --uid 10001 aic

COPY aic_common aic_common
COPY error_logger_function error_logger_function

USER aic

CMD ["sh", "-c", "exec uvicorn error_logger_function.main:app --host 0.0.0.0 --port ${PORT}"]
