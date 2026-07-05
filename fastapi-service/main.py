import os
import time
import uuid
import logging
import json
import asyncio
import tempfile
from datetime import datetime
from contextvars import ContextVar
from fastapi import FastAPI, Request, Response, HTTPException
import asyncpg
import redis.asyncio as aioredis
import requests

# 1. OpenTelemetry Initialization
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.requests import RequestsInstrumentor

resource = Resource.create(attributes={
    "service.name": "fastapi-service",
    "service.version": "1.0.0"
})

provider = TracerProvider(resource=resource)
otlp_endpoint = os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4317")
processor = BatchSpanProcessor(
    OTLPSpanExporter(endpoint=otlp_endpoint)
)
provider.add_span_processor(processor)
trace.set_tracer_provider(provider)

tracer = trace.get_tracer("fastapi-service")
RequestsInstrumentor().instrument()

# 2. Structured JSON Logging Setup
request_id_var = ContextVar("request_id", default="")

class JsonFormatter(logging.Formatter):
    def format(self, record):
        span = trace.get_current_span()
        trace_id = ""
        span_id = ""
        if span and span.get_span_context().is_valid:
            trace_id = format(span.get_span_context().trace_id, '032x')
            span_id = format(span.get_span_context().span_id, '016x')
        
        log_record = {
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "level": record.levelname,
            "service": "fastapi-service",
            "trace_id": trace_id,
            "span_id": span_id,
            "request_id": request_id_var.get(),
            "message": record.getMessage()
        }
        if record.exc_info:
            log_record["stack_trace"] = self.formatException(record.exc_info)
            log_record["message"] = f"{log_record['message']} | Error: {log_record['stack_trace']}"
        return json.dumps(log_record)

logger = logging.getLogger("fastapi-service")
logger.setLevel(logging.INFO)

# Create logs directory
os.makedirs("/app/logs", exist_ok=True)

file_handler = logging.FileHandler("/app/logs/fastapi.log")
file_handler.setFormatter(JsonFormatter())
logger.addHandler(file_handler)

console_handler = logging.StreamHandler()
console_handler.setFormatter(JsonFormatter())
logger.addHandler(console_handler)

# 3. FastAPI App Configuration
app = FastAPI(title="FastAPI Observability Service")

# Auto-instrument FastAPI routes
FastAPIInstrumentor.instrument_app(app)

# 4. Prometheus Metrics Setup
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST

HTTP_REQUESTS_TOTAL = Counter(
    "http_requests_total",
    "Total number of HTTP requests",
    ["method", "endpoint", "status_code"]
)

HTTP_REQUEST_DURATION_SECONDS = Histogram(
    "http_request_duration_seconds",
    "HTTP request latency in seconds",
    ["method", "endpoint"]
)

# 5. Database & Redis Clients
db_pool = None
redis_client = None

@app.on_event("startup")
async def startup():
    global db_pool, redis_client
    
    # DB connection
    db_url = os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@postgres:5432/monitoring")
    logger.info(f"Initializing database pool for {db_url}...")
    for i in range(5):
        try:
            db_pool = await asyncpg.create_pool(
                dsn=db_url,
                min_size=2,
                max_size=10
            )
            logger.info("Database pool initialized successfully.")
            break
        except Exception as e:
            logger.warning(f"Database connection attempt {i+1} failed: {e}. Retrying in 2 seconds...")
            await asyncio.sleep(2)
    else:
        logger.error("Failed to initialize database pool after 5 attempts.")

    # Redis connection
    redis_url = os.environ.get("REDIS_URL", "redis://redis:6379")
    logger.info(f"Initializing Redis client at {redis_url}...")
    for i in range(5):
        try:
            redis_client = aioredis.from_url(redis_url)
            await redis_client.ping()
            logger.info("Redis connection established successfully.")
            break
        except Exception as e:
            logger.warning(f"Redis connection attempt {i+1} failed: {e}. Retrying in 2 seconds...")
            await asyncio.sleep(2)
    else:
        logger.error("Failed to connect to Redis after 5 attempts.")

@app.on_event("shutdown")
async def shutdown():
    logger.info("Shutting down resources...")
    if db_pool:
        await db_pool.close()
        logger.info("Database pool closed.")
    if redis_client:
        await redis_client.close()
        logger.info("Redis client closed.")

# 6. Middlewares
@app.middleware("http")
async def correlation_and_metrics_middleware(request: Request, call_next):
    # Skip logging and metrics for healthcheck and metrics scraping endpoints to avoid noise
    endpoint = request.url.path
    if endpoint in ["/metrics", "/health"]:
        return await call_next(request)

    # Extract correlation ID from header (e.g., from upstream Express service)
    req_id = request.headers.get("x-request-id") or str(uuid.uuid4())
    token = request_id_var.set(req_id)
    
    method = request.method
    logger.info(f"Incoming request {method} {endpoint}")
    start_time = time.time()
    
    try:
        response = await call_next(request)
        duration = time.time() - start_time
        
        # Record metrics
        HTTP_REQUESTS_TOTAL.labels(
            method=method,
            endpoint=endpoint,
            status_code=str(response.status_code)
        ).inc()
        HTTP_REQUEST_DURATION_SECONDS.labels(
            method=method,
            endpoint=endpoint
        ).observe(duration)
        
        logger.info(f"Finished request {method} {endpoint} | status={response.status_code} | duration={duration:.4f}s")
        response.headers["X-Request-ID"] = req_id
        return response
    except Exception as e:
        duration = time.time() - start_time
        HTTP_REQUESTS_TOTAL.labels(
            method=method,
            endpoint=endpoint,
            status_code="500"
        ).inc()
        HTTP_REQUEST_DURATION_SECONDS.labels(
            method=method,
            endpoint=endpoint
        ).observe(duration)
        
        logger.error(f"Failed request {method} {endpoint} | duration={duration:.4f}s | error={str(e)}", exc_info=True)
        raise e
    finally:
        request_id_var.reset(token)

# 7. Routes & Stress Simulations

@app.get("/health")
def health():
    return {"status": "ok"}

@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

# CPU Stress simulation: block a thread in a CPU intensive loop
def spin_cpu(duration: int):
    end_time = time.time() + duration
    while time.time() < end_time:
        # Simple computation
        _ = 99999 * 99999

@app.get("/cpu-stress")
async def cpu_stress(duration: int = 10):
    logger.info(f"Running CPU stress simulation for {duration} seconds")
    await asyncio.to_thread(spin_cpu, duration)
    logger.info("CPU stress simulation finished")
    return {"status": "success", "message": f"Spun CPU for {duration} seconds"}

# Memory Leak simulation
leaked_memory = []

@app.get("/memory-leak")
async def memory_leak(chunks: int = 1, size_mb: int = 10):
    logger.warning(f"Memory leak simulation: appending {chunks} chunk(s) of {size_mb}MB to global list")
    for _ in range(chunks):
        leaked_memory.append("x" * (size_mb * 1024 * 1024))
    
    total_leaked = len(leaked_memory) * size_mb
    logger.warning(f"Current simulated leak total: {total_leaked}MB")
    return {
        "status": "success",
        "allocated_mb": chunks * size_mb,
        "total_simulated_leak_mb": total_leaked
    }

@app.get("/memory-leak/reset")
async def memory_leak_reset():
    logger.info("Clearing simulated memory leak")
    leaked_memory.clear()
    import gc
    gc.collect()
    return {"status": "success", "message": "Leaked memory cleared"}

# Disk IO stress
def write_read_disk(duration: int):
    end_time = time.time() + duration
    chunk = b"x" * 1024 * 1024 # 1MB chunk
    
    with tempfile.NamedTemporaryFile(delete=False) as temp_file:
        file_path = temp_file.name
        
    try:
        while time.time() < end_time:
            # Write 20MB
            with open(file_path, "wb") as f:
                for _ in range(20):
                    f.write(chunk)
                    f.flush()
            # Read 20MB
            with open(file_path, "rb") as f:
                _ = f.read()
    finally:
        try:
            os.remove(file_path)
        except Exception:
            pass

@app.get("/disk-io")
async def disk_io(duration: int = 10):
    logger.info(f"Running Disk IO stress simulation for {duration} seconds")
    await asyncio.to_thread(write_read_disk, duration)
    logger.info("Disk IO stress simulation finished")
    return {"status": "success", "message": f"Executed heavy disk IO for {duration} seconds"}

# Error Storm simulation
@app.get("/error-storm")
async def error_storm(count: int = 5):
    logger.error(f"Simulating error storm: logging {count} mock errors")
    for i in range(count):
        try:
            raise RuntimeError(f"Simulated exception {i + 1} of {count} in storm")
        except RuntimeError as e:
            logger.error(f"Error storm detail {i+1}", exc_info=True)
    
    # Trigger HTTP 500 response
    raise HTTPException(status_code=500, detail="Internal Server Error: simulated error storm exception")

# Slow API simulation
@app.get("/slow-api")
async def slow_api(delay: int = 5):
    logger.info(f"Running Slow API simulation: delaying response by {delay} seconds")
    await asyncio.sleep(delay)
    logger.info("Slow API delay finished")
    return {"status": "success", "delay_seconds": delay}

# DB Stress simulation: pg_sleep
@app.get("/db-stress")
async def db_stress(duration: int = 5):
    logger.info(f"Running DB stress simulation: running pg_sleep({duration})")
    if not db_pool:
        logger.error("DB Pool not available")
        raise HTTPException(status_code=503, detail="Database pool not initialized")
        
    with tracer.start_as_current_span("postgres-db-stress") as span:
        span.set_attribute("db.system", "postgresql")
        span.set_attribute("db.statement", f"SELECT pg_sleep({duration})")
        async with db_pool.acquire() as conn:
            await conn.execute(f"SELECT pg_sleep($1)", duration)
            
    logger.info("DB stress query completed")
    return {"status": "success", "message": f"DB pg_sleep execution for {duration}s finished"}

# Thread Pool stress simulation: block thread pool threads
def blocking_worker(idx: int):
    logger.info(f"Blocking worker {idx} starting")
    time.sleep(2)
    logger.info(f"Blocking worker {idx} ending")

@app.get("/thread-pool-stress")
async def thread_pool_stress(count: int = 15):
    logger.info(f"Running Thread Pool stress simulation with {count} tasks")
    tasks = [asyncio.to_thread(blocking_worker, i) for i in range(count)]
    await asyncio.gather(*tasks)
    logger.info("Thread Pool stress simulation finished")
    return {"status": "success", "message": f"Executed {count} blocking operations"}

# Network Stress simulation: call Express service slow endpoint
@app.get("/network-stress")
async def network_stress(delay: int = 5):
    logger.info(f"Running Network stress: calling express-service slow endpoint with delay {delay}s")
    
    with tracer.start_as_current_span("http-outbound-network-stress") as span:
        span.set_attribute("http.method", "GET")
        url = f"http://express-service:8080/slow-api?delay={delay}"
        span.set_attribute("http.url", url)
        
        headers = {}
        # Trace context and request id headers are injected automatically by requests instrumentor
        headers["x-request-id"] = request_id_var.get()
        
        def run_req():
            return requests.get(url, headers=headers, timeout=delay + 5)
            
        try:
            res = await asyncio.to_thread(run_req)
            logger.info(f"Outbound network request finished with status={res.status_code}")
            return {"status": "success", "express_response_status": res.status_code}
        except Exception as e:
            logger.error(f"Outbound network request failed: {e}", exc_info=True)
            raise HTTPException(status_code=502, detail=f"Failed to communicate with Express: {str(e)}")

# Test Propagation & DB/Redis operations endpoint
@app.get("/fastapi-db-redis")
async def fastapi_db_redis(key: str = "demo_key", val: str = "demo_val"):
    logger.info(f"Running FastAPI DB & Redis propagation: key={key}, val={val}")
    
    # 1. Postgres Operation
    db_res = None
    if db_pool:
        with tracer.start_as_current_span("postgres-audit-op") as span:
            span.set_attribute("db.system", "postgresql")
            async with db_pool.acquire() as conn:
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS audit_logs (
                        id SERIAL PRIMARY KEY,
                        timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        message VARCHAR(255)
                    )
                """)
                await conn.execute("INSERT INTO audit_logs (message) VALUES ($1)", f"Inserted via propagation endpoint for key={key}")
                db_res = await conn.fetchval("SELECT COUNT(*) FROM audit_logs")
                span.set_attribute("db.result_count", db_res)
                logger.info(f"Audit log inserted, count is {db_res}")
    else:
        logger.warning("DB Pool not available, skipping database audit insert")

    # 2. Redis Cache Operation
    redis_res = None
    if redis_client:
        with tracer.start_as_current_span("redis-cache-op") as span:
            span.set_attribute("db.system", "redis")
            await redis_client.set(key, val, ex=60)
            redis_res = await redis_client.get(key)
            if isinstance(redis_res, bytes):
                redis_res = redis_res.decode('utf-8')
            logger.info(f"Redis cache set & get verified: {key}={redis_res}")
    else:
        logger.warning("Redis client not available, skipping cache verify")
        
    return {
        "status": "success",
        "service": "fastapi-service",
        "db_audit_log_count": db_res,
        "redis_value": redis_res
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
