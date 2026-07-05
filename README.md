# Distributed Microservices Observability & AIOps Demo

This repository implements an end-to-end telemetry and observability playground designed to simulate production failures in microservices. It generates realistic metrics, structured JSON logs, and distributed traces suitable for AIOps modeling, root cause analysis (RCA), and anomaly detection.

## Architecture Diagram

```mermaid
flowchart TD
    User([User Request / Test Client]) -->|HTTP| Express[Express Node.js Service]
    User -->|HTTP| FastAPI[FastAPI Python Service]
    Express -->|HTTP downstream| FastAPI
    FastAPI -->|psycopg2| Postgres[(PostgreSQL DB)]
    FastAPI -->|redis-py| Redis[(Redis Cache)]
    Express -->|pg| Postgres
    Express -->|redis| Redis
    
    subgraph Telemetry Pipeline
        OTelSDK[OpenTelemetry SDK] -.->|Traces OTLP| OTelColl[OpenTelemetry Collector]
        OTelColl -->|Forward OTLP| Jaeger[Jaeger UI]
        
        AppLogs[JSON Log Files] -->|Shared Vol| Promtail[Promtail Log Shipper]
        Promtail -->|Loki Push API| Loki[Grafana Loki]
        
        Prometheus[Prometheus Server] -->|Scrape HTTP| Express
        Prometheus -->|Scrape HTTP| FastAPI
        Prometheus -->|Scrape Metrics| PostgresExp[PostgreSQL Exporter]
        Prometheus -->|Scrape Metrics| RedisExp[Redis Exporter]
        Prometheus -->|Scrape Containers| cAdvisor[Google cAdvisor]
        Prometheus -->|Scrape Host| NodeExp[Node Exporter]
        
        Alertmanager[Alertmanager] <-->|Rules Evaluation| Prometheus
        Alertmanager -->|Webhook Alerts| Express
    end
    
    subgraph Frontend
        Grafana[Grafana Visualization] -->|Query Metrics| Prometheus
        Grafana -->|Query Logs| Loki
        Grafana -->|Query Traces| Jaeger
    end
```

## Infrastructure Port Mappings

| Service | Port | Description | Credentials / Defaults |
| :--- | :--- | :--- | :--- |
| **Grafana** | `3000` | UI Dashboard for metrics, logs, and traces | User: `admin` / Password: `admin` |
| **Prometheus** | `9090` | Time-series metrics engine and rules evaluator | UI at `http://localhost:9090` |
| **Alertmanager** | `9093` | Alert routing, grouping, and deduplication | UI at `http://localhost:9093` |
| **Jaeger** | `16686` | Distributed trace query and visualizer | UI at `http://localhost:16686` |
| **Express Service** | `8080` | Entrypoint Node.js REST API | UI at `http://localhost:8080` |
| **FastAPI Service** | `8000` | Downstream Python REST API | UI at `http://localhost:8000` |
| **cAdvisor** | `8089` | Docker container metrics | Scraped directly by Prometheus |
| **Node Exporter** | `9100` | Host metrics exporter | Scraped directly by Prometheus |

---

## Getting Started

### Prerequisites
- Docker and Docker Compose installed.
- Python 3 installed (optional, only to run the local test harness `verify.py`).

### 1. Build and Run the Stack
Start all 15 services concurrently:
```bash
docker compose up -d --build
```
Verify all containers are healthy:
```bash
docker compose ps
```

### 2. Access the Dashboards
1. Open **Grafana** at `http://localhost:3000`. Login with `admin` / `admin`.
2. Navigate to **Dashboards** -> **Browse** -> **Observability & AIOps** folder.
3. You will find:
   - **System Infrastructure Dashboard**: Details CPU, Memory, Disk Space, Disk I/O, Network traffic, and Container Restarts.
   - **Application Services Dashboard**: Displays HTTP Request rates, p95 latencies, HTTP 500 rates, database backends, Redis clients, and live logs from Loki.
4. Open **Jaeger** at `http://localhost:16686` to query traces.

---

## Simulating Production Failures (Failure Modes)

You can trigger simulated failures by hitting the following API endpoints (on either `localhost:8080` or `localhost:8000` unless specified).

### 1. CPU Saturation (`/cpu-stress`)
- **Action**: Spins up computation worker threads across all cores, keeping CPU utilization above 90% for a set duration.
- **Parameters**: `?duration=15` (seconds)
- **Log generation**: Logs high CPU load start and stop warnings.

### 2. Memory Leak (`/memory-leak`)
- **Action**: Allocates a large heap block (~20MB) and stores it in a global array. Memory usage will grow monotonically with each hit.
- **Parameters**: `?size_mb=20`
- **Log generation**: Logs warning messages indicating growing memory footprint.

### 3. Disk I/O Saturation (`/disk-io`)
- **Action**: Writes large files to log directory, reads them back, calls `fsync` to force write-through cache flushing, and cleans up.
- **Parameters**: `?size_mb=50&iterations=5`
- **Log generation**: Logs Disk I/O operations and total duration.

### 4. Error Storm (`/error-storm`)
- **Action**: Generates thousands of mock exceptions, writes them to the log file (producing stack traces in Loki), and returns an HTTP 500 error.
- **Parameters**: `?count=500`

### 5. High Latency (`/slow-api`)
- **Action**: Adds a random delay between 3 and 8 seconds.
- **Log generation**: Logs request duration and latency metrics.

### 6. Database Connection Exhaustion (`/db-stress`)
- **Action**: Spawns multiple concurrent database connections and holds them open for 5 seconds without returning them, triggering pool exhaustion.
- **Parameters**: `?connections=150`

### 7. Thread Pool Exhaustion (`/thread-pool-stress`)
- **Action**: Blocks worker threads synchronously.
  - In Node.js: Saturates libuv thread pool with expensive PBKDF2 operations.
  - In FastAPI: Blocks the synchronous anyio execution thread pool using `time.sleep`.

### 8. Network Latency Propagation (`/network-stress`)
- **Action**: Connects to the downstream service with a latency payload. Trace headers are propagated to show full downstream dependency bottlenecks.

---

## Running Verification

We provide a Python utility to verify the health of the observability stack and trigger simulations.

### Setup python verification script (local host)
1. Copy the script from your app data path, or use it directly:
   `C:/Users/HP/.gemini/antigravity-ide/brain/8a5cad6e-f2b0-4850-958a-420fc52ec46e/scratch/verify.py`

2. Show help:
   ```bash
   python verify.py
   ```

3. Run verification check on all telemetry backends:
   ```bash
   python verify.py check all
   ```

4. Trigger a failure mode:
   ```bash
   python verify.py trigger express error-storm
   python verify.py trigger fastapi cpu-stress
   ```

## AIOps Incident Routing Webhook
When alerts fire inside **Alertmanager**, they are routed automatically to the Node.js Express service at `POST /webhook/alerts`. 

The Express service intercepts these alerts and prints a structured AIOps routing decision:
```json
{
  "timestamp": "2026-07-04T12:39:15.123Z",
  "level": "WARN",
  "service": "express-service",
  "trace_id": "00000000000000000000000000000000",
  "span_id": "0000000000000000",
  "request_id": "none",
  "message": "[AIOps-Routing] Incident \"Http5xxErrorRateHigh\" is FIRING (Severity: critical). Automatically routed to: Frontend/Node Platform Team. Details: HTTP 5xx error rate for job express-service is 82.50%."
}
```
This logs routing decisions instantly in Loki, showing how an AI engine or automation platform can react without human intervention.
