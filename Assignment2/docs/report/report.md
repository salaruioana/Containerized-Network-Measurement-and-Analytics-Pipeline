# Serverless Network Measurement Pipeline on Knative

**AIC 2026 · Assignment 2 · Group 05 · Report**

| Member | Responsibility |
|---|---|
| Yaron Rüger | Measurement API |
| Sebastian Hietsch | Storage Function |
| Attila Léhárt | Analytics Function |
| Ioana Salaru | Report Function, Error Logger Function |
| Oliver Klager | Platform: Minikube, Knative, Garage, Redis, Broker and Triggers, integration |

Every claim in this report is backed by evidence from our cluster. Each evidence item shows the command as it was run, its output, and a short explanation of what it proves. Excerpts are shortened (…), never edited. The files under `evidence/` of our repository hold the full outputs.

<!-- Each include line below pulls in an owner's file when the report is built.
     The headings in this file own the numbering. See README.md next to it. -->

## 1 Architecture

> **Open (Oliver):** event flow diagram (API → Broker → Triggers → three functions, plus the error logger on `measurement.failed`); why only the API is public; why no function calls another; the three workflows as paths through the job state machine.

## 2 Components

### 2.1 Measurement API

<!-- include: ../measurement-api-report-section.md -->

### 2.2 Storage Function

<!-- include: ../storage-function-section.md -->

### 2.3 Analytics Function

<!-- include: ../analytics-function-section.md -->

### 2.4 Report Function

<!-- include: ../report-function-section.md -->

### 2.5 Error Logger Function

<!-- include: ../error-logger-function-section.md -->

### 2.6 Platform and Deployment

<!-- include: ../deployment-section.md -->

## 3 State, Delivery and Idempotency

> **Open (Oliver):** where each piece of state lives (Redis `job:` and `meas:` hashes, Garage `measurements` and `reports`); at-least-once delivery through the Broker and its retry policy; when a function answers 2xx, 204 or 503; why every handler is idempotent; InMemoryChannel against the durable RabbitMQ queues of Assignment 1.

## 4 Tests and Evidence

### 4.1 Automated Tests

> **Open (Oliver):** unit test count per service, the public and extended black-box suites, the Bruno collection, and their results on the cluster.

### 4.2 Deployment

<!-- include: ../../evidence/deployment.md -->

### 4.3 Workflows A–C

<!-- include: ../../evidence/workflows.md -->

<!-- include: ../../evidence/raw-object-evidence.md part=1 -->

### 4.4 Eventing Trace

<!-- include: ../../evidence/eventing-trace.md -->

### 4.5 Garage and Redis

<!-- include: ../../evidence/garage-and-redis.md -->

### 4.6 Idempotency

<!-- include: ../../evidence/idempotency.md -->

<!-- include: ../../evidence/raw-object-evidence.md part=2 -->

### 4.7 Scale-to-Zero and Cold Start

<!-- include: ../../evidence/scale-to-zero.md -->

## 5 Limitations and Lessons

> **Open (Oliver):** what the system does not handle (for example events lost by InMemoryChannel), and what we would change.

## 6 Use of AI

> **Open (Oliver):** which AI tools were used, for what, and how the results were checked.
