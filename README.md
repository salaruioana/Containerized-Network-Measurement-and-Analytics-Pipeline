# Containerized Network Measurement and Analytics Pipeline

A distributed, event-driven system for collecting, storing, and analyzing network measurements, generating QoS reports, and exposing results through a REST API.

The project was developed across two assignments for the **Advanced Internet Computing** course at TU Wien. Both assignments implement the same core measurement and analytics workflows using different architectural approaches: containerized microservices and serverless functions.

## Project Overview

The system processes network measurements asynchronously. Clients submit measurements through a REST API, while independent services handle storage, analytics, and report generation through message-driven communication.

The system supports three workflows:

- **Workflow A – Store:** Submit and persist a network measurement.
- **Workflow B – Store and Analyze:** Submit a measurement, persist it, perform QoS analysis, and generate a report.
- **Workflow C – Analyze Stored Measurement:** Run an analysis on a previously stored measurement and generate a report.

Each component has a dedicated responsibility. Services and functions are stateless, with persistent state maintained in Redis and object storage.

## Architecture

Both assignments follow the same logical processing pipeline:

```text
                    +----------------+
                    |     Client     |
                    +-------+--------+
                            |
                            v
                    +----------------+
                    |   API Gateway  |
                    +-------+--------+
                            |
                       Event Broker
                            |
             +--------------+--------------+
             |              |              |
             v              v              v
        +---------+    +----------+   +----------+
        | Storage |    | Analytics|   |  Report  |
        | Service |    | Service  |   | Service  |
        +----+----+    +-----+----+   +-----+----+
             |               |              |
             +---------------+--------------+
                             |
                    +--------+--------+
                    |                 |
                    v                 v
                 +------+        +---------+
                 | Redis|        |  Garage |
                 +------+        | Storage |
                                 +---------+
```

The actual event flow depends on the selected workflow and assignment.

### Core Components

| Component | Responsibility |
|---|---|
| API Gateway | Accepts HTTP requests, validates input, creates jobs, and exposes measurement and report endpoints. |
| Storage | Persists raw measurements and their metadata. |
| QoS Analytics | Computes measurement statistics, detects anomalies, and evaluates quality. |
| Report | Generates and persists analysis reports. |
| Redis | Stores job states and measurement metadata. |
| Garage | Provides persistent object storage for measurements and reports. |
| Message Broker | Enables asynchronous communication between components. |

## Assignment 1 – Containerized Microservices

The first assignment implements the pipeline as a containerized, event-driven microservices architecture.

**Communication:** RabbitMQ with asynchronous message queues.

**Deployment:** Docker Compose and Kubernetes.

### Architecture

The API Gateway is the only component exposed through HTTP. The remaining three services operate as independent queue consumers.

```text
Client
  |
  v
API Gateway
  |
  +---- measurement.created ------------> Storage Service
  |
  +---- measurement.analysis.requested -> Analytics Service
                                            |
                                            v
                                      analysis.completed
                                            |
                                            v
                                       Report Service
```

### Key Technologies

- Docker and Docker Compose
- Kubernetes
- RabbitMQ
- Redis
- Garage Object Storage
- Python

### Main Characteristics

- Independent containerized services.
- Asynchronous communication through RabbitMQ.
- Persistent storage using Redis and Garage volumes.
- Stateless service implementations.
- At-least-once message delivery and idempotent processing.
- Kubernetes deployment with multiple replicas for at least one stateless service.

## Assignment 2 – Serverless Application with Knative

The second assignment implements the same logical pipeline using a serverless, event-driven architecture.

Instead of traditional queue consumers, the processing components are deployed as Knative Services that receive events through a Knative Eventing Broker.

**Communication:** CloudEvents 1.0 over HTTP using binary mode.

**Deployment:** Kubernetes with Knative Serving and Knative Eventing.

### Architecture

The Measurement API is the only publicly accessible Knative Service. The three processing functions are private and receive events through the broker.

```text
Client
  |
  v
Measurement API
  |
  v
Knative Broker
  |
  +---- measurement.created ------------> Storage Function
  |
  +---- measurement.analysis.requested -> Analytics Function
                                            |
                                            v
                                      analysis.completed
                                            |
                                            v
                                        Report Function
```

### Key Technologies

- Kubernetes
- Knative Serving 1.22.1
- Knative Eventing 1.22.2
- Kourier 1.22.1
- MTChannelBasedBroker / InMemoryChannel
- Redis
- Garage Object Storage
- Docker
- Minikube
- Python

### Main Characteristics

- Event-driven communication through CloudEvents.
- Serverless functions deployed as Knative Services.
- Automatic scaling, including scale-to-zero.
- Private event consumers and a public HTTP API.
- Persistent state externalized to Redis and Garage.
- Idempotent event processing to handle message redelivery.
- Kubernetes-based deployment with independent function images.

## API and Processing Workflows

Both assignments expose the same core REST API:

| Method | Endpoint | Description |
|---|---|---|
| POST | `/measurements` | Submit a measurement for storage. |
| POST | `/measurements/analyze` | Submit a measurement for storage and analysis. |
| POST | `/measurements/{measurement_id}/analyze` | Analyze an existing measurement. |
| GET | `/jobs/{job_id}` | Retrieve job status and available results. |
| GET | `/measurements/{measurement_id}` | Retrieve measurement metadata. |
| GET | `/reports/{report_id}` | Retrieve a generated report. |
| GET | `/health` | Check API health. |

All submission requests are asynchronous and return HTTP `202 Accepted` once the corresponding event has been successfully published.

Reports can also be retrieved in CSV format using `?format=csv`.

### QoS Analytics

The analytics component processes network measurement samples and calculates metrics such as:

- Average latency.
- Minimum and maximum latency.
- Jitter.
- Packet loss percentage.
- Threshold-based anomaly detection.
- Overall quality classification (`nominal`, `degraded`, or `critical`).

### Job Lifecycle

Jobs progress through the following states:

```text
queued → stored → analyzed → completed
```

The exact transitions depend on the selected workflow. Failures are represented through dedicated status values.

## Storage and Persistence

Both implementations use the same general persistence model:

- **Redis:** Job lifecycle information and measurement metadata.
- **Garage:** Raw measurement objects and generated report documents.

Reports embed their analysis results. CSV output is generated dynamically by the API rather than stored as separate objects.

## Repository Structure

The repository contains the implementations of the two assignments, organized according to their respective deployment and architectural requirements.

---

*Developed as part of the Advanced Internet Computing course at TU Wien, 2026.*
