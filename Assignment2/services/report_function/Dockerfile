# Build context: services/
FROM python:3.12-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PORT=8080

# Install dependencies before copying source code.
COPY report_function/requirements.txt requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

RUN useradd --create-home --uid 10001 aic

# Shared package and service source.
COPY aic_common aic_common
COPY report_function report_function

USER aic

# Knative sets PORT.
CMD ["sh", "-c", "exec uvicorn report_function.main:app --host 0.0.0.0 --port ${PORT}"]
