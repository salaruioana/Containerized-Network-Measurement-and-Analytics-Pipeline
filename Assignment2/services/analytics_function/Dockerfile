FROM python:3.12-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PORT=8080

# Install dependencies before copying source code
COPY analytics_function/requirements.txt requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

RUN useradd --create-home --uid 10001 aic

COPY aic_common aic_common
COPY analytics_function analytics_function

USER aic

# Knative sets $PORT 
CMD ["sh", "-c", "exec uvicorn analytics_function.main:app --host 0.0.0.0 --port ${PORT}"]
