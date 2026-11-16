# One Dockerfile and one requirements.txt per service. The build context is
# services/, so the shared package aic_common is in reach:
#
#   docker build -f measurement_api/Dockerfile -t dev.local/measurement-api:dev .
#
# The other three services copy this file and replace `measurement_api`. Keep
# the steps in this order: with equal requirements the images share the layers
# up to the dependencies.
FROM python:3.12-slim
WORKDIR /app
# Unbuffered, or the logs sit in a pipe buffer and `kubectl logs` shows nothing
# until the process exits.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PORT=8080
# Requirements first, so a source change does not reinstall the dependencies.
COPY measurement_api/requirements.txt requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
RUN useradd --create-home --uid 10001 aic
COPY aic_common aic_common
COPY measurement_api measurement_api
USER aic
# Knative sets $PORT and the container must listen on it.
CMD ["sh", "-c", "exec uvicorn measurement_api.main:app --host 0.0.0.0 --port ${PORT}"]
