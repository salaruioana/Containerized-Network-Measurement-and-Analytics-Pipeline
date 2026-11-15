# One base stage installs the dependencies and the shared package. Each service
# is a thin target on top of it with its own code and its own entrypoint.
# Four targets, four images, one process each.
#
#   docker build --target <measurement-api|storage-function|analytics-function|report-function> .
#
# The build context is this directory. Every target serves HTTP, because a
# Knative Service receives its events as HTTP POST requests from the broker.
#
# Knative sets $PORT and the container must listen on it. Build and load the
# images before you apply the manifests, see §2.6.2:
#
#   docker build --target measurement-api -t dev.local/measurement-api:dev .
#   minikube image load dev.local/measurement-api:dev
#
# The measurement-api target is filled in as a worked example. The other three
# are yours.

FROM python:3.12-slim AS base
WORKDIR /app
# Unbuffered, or the logs sit in a pipe buffer and `kubectl logs` shows nothing
# until the process exits.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PORT=8080
# Requirements first, so a source change does not reinstall the dependencies.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY aic_common aic_common
RUN useradd --create-home --uid 10001 aic
USER aic

FROM base AS measurement-api
COPY measurement_api measurement_api
CMD ["sh", "-c", "exec uvicorn measurement_api.main:app --host 0.0.0.0 --port ${PORT}"]

# TODO: storage-function. Copy `storage_function` and serve
# `storage_function.main:app` the same way.

# TODO: analytics-function.

# TODO: report-function.
