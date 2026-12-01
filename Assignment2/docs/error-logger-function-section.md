# Error Logger Function

*Owner: Ioana Salaru. Code: `services/error_logger_function/main.py`. Tests: `services/tests/test_error_logger_function.py`, `tests/test_error_logger_integration.py`. Manifest: `knative/error-logger-function.yaml`.*

The Error Logger Function is a private Knative Service that consumes `measurement.failed` CloudEvents through the Knative Broker. It processes failure events and records structured error information in the service logs.

## Failure Event Processing

The function receives events delivered by the `error-logger-function` Trigger, which subscribes to the `default` Broker and filters events by the `measurement.failed` event type.

For each incoming event, the function parses the binary-mode CloudEvent and validates its payload against the `MeasurementFailed` data model.

For a valid event, it creates a structured JSON log record containing:

- `event_id`: the CloudEvent identifier;
- `event_source`: the component that emitted the event;
- `event_type`: the CloudEvent type;
- `job_id`: the associated job identifier;
- `measurement_id`: the affected measurement identifier;
- `timestamp`: the timestamp included in the event;
- `stage`: the pipeline stage where the failure occurred;
- `error`: the failure description.

The record is serialized as JSON and written to the service log using the error logging level.

## Error Handling

Malformed CloudEvents are discarded with HTTP `204`, since redelivery cannot correct an invalid event. The function logs a warning and does not attempt to process the invalid payload.

If writing a valid failure record to the service log raises an exception, the function logs the exception and returns HTTP `500`. This allows the Knative Broker to retry event delivery.

After successfully logging a valid event, the function returns HTTP `204`.

## Deployment and Integration

The Error Logger Function runs as a private Knative Service and is invoked through the `error-logger-function` Trigger. The Trigger subscribes to the `default` Broker and filters for events whose type is `measurement.failed`.

The service is included in the project's build-and-load script and uses the `dev.local/error-logger-function:dev` image.

Failure records are written to the container's log output and can be inspected using `kubectl logs`. The function does not maintain a separate persistent error store in Redis or Garage.

## Testing

The Error Logger Function is covered by unit tests and an integration test. The tests verify:

- the health endpoint response;
- parsing and validation of valid `measurement.failed` CloudEvents;
- construction of the structured JSON failure record with the expected event and measurement fields;
- handling of malformed events without recording them as valid failures;
- HTTP `500` responses when logging fails;
- delivery of a `measurement.failed` event through the Knative Broker and its appearance in the Error Logger service logs.