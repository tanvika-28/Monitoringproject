// 1. OpenTelemetry Initialization (Must run before loading Express or other dependencies)
const { NodeSDK } = require('@opentelemetry/sdk-node');
const { getNodeAutoInstrumentations } = require('@opentelemetry/auto-instrumentations-node');
const { OTLPTraceExporter } = require('@opentelemetry/exporter-trace-otlp-grpc');

const sdk = new NodeSDK({
  traceExporter: new OTLPTraceExporter({
    url: process.env.OTEL_EXPORTER_OTLP_ENDPOINT || 'grpc://otel-collector:4317',
  }),
  instrumentations: [getNodeAutoInstrumentations()],
});

sdk.start();

// 2. Load Core Dependencies
const express = require('express');
const winston = require('winston');
const client = require('prom-client');
const { Pool } = require('pg');
const { createClient } = require('redis');
const axios = require('axios');
const fs = require('fs');
const path = require('path');
const { AsyncLocalStorage } = require('async_hooks');
const api = require('@opentelemetry/api');

// 3. Structured JSON Logging Setup
const asyncLocalStorage = new AsyncLocalStorage();
const logDir = '/app/logs';
if (!fs.existsSync(logDir)) {
  fs.mkdirSync(logDir, { recursive: true });
}

const customFormat = winston.format.printf(({ level, message }) => {
  const store = asyncLocalStorage.getStore();
  const requestId = store ? store.requestId : '';

  const activeSpan = api.trace.getActiveSpan();
  let traceId = '';
  let spanId = '';
  if (activeSpan) {
    const context = activeSpan.spanContext();
    traceId = context.traceId;
    spanId = context.spanId;
  }

  const logRecord = {
    timestamp: new Date().toISOString(),
    level: level.toUpperCase(),
    service: 'express-service',
    trace_id: traceId,
    span_id: spanId,
    request_id: requestId,
    message: message
  };

  return JSON.stringify(logRecord);
});

const logger = winston.createLogger({
  level: 'info',
  format: customFormat,
  transports: [
    new winston.transports.Console(),
    new winston.transports.File({ filename: path.join(logDir, 'express.log') })
  ]
});

// 4. Prometheus Metrics Setup
client.collectDefaultMetrics();

const httpRequestsTotal = new client.Counter({
  name: 'http_requests_total',
  help: 'Total number of HTTP requests',
  labelNames: ['method', 'endpoint', 'status_code']
});

const httpRequestDuration = new client.Histogram({
  name: 'http_request_duration_seconds',
  help: 'HTTP request latency in seconds',
  labelNames: ['method', 'endpoint']
});

// Custom CPU Metrics
const processCpuUsagePercent = new client.Gauge({
  name: 'process_cpu_usage_percent',
  help: 'Process CPU usage percentage'
});

const requestQueueLength = new client.Gauge({
  name: 'request_queue_length',
  help: 'Request queue length'
});

const activeRequests = new client.Gauge({
  name: 'active_requests',
  help: 'Number of active requests'
});

const eventLoopLagSeconds = new client.Gauge({
  name: 'event_loop_lag_seconds',
  help: 'Event loop lag in seconds'
});

// Custom Disk I/O Metrics
const diskReadBytesTotal = new client.Counter({
  name: 'disk_read_bytes_total',
  help: 'Total bytes read from disk'
});

const diskWriteBytesTotal = new client.Counter({
  name: 'disk_write_bytes_total',
  help: 'Total bytes written to disk'
});

const diskIoTimeSeconds = new client.Gauge({
  name: 'disk_io_time_seconds',
  help: 'Disk IO time in seconds'
});

const diskQueueLength = new client.Gauge({
  name: 'disk_queue_length',
  help: 'Disk queue length'
});

const filesystemUsagePercent = new client.Gauge({
  name: 'filesystem_usage_percent',
  help: 'Filesystem usage percentage'
});

// Custom Error Storm Metrics
const httpErrorsTotal = new client.Counter({
  name: 'http_errors_total',
  help: 'Total number of HTTP errors'
});

const http5xxRate = new client.Gauge({
  name: 'http_5xx_rate',
  help: 'HTTP 5xx error rate percentage'
});

// Background loop for CPU and Event Loop lag monitoring
let lastCpuUsage = process.cpuUsage();
let lastCpuTime = process.hrtime();
let lastTime = Date.now();

setInterval(() => {
  // 1. Event Loop Lag
  const now = Date.now();
  const lag = (now - lastTime - 1000) / 1000;
  eventLoopLagSeconds.set(Math.max(0, lag));
  lastTime = now;

  // 2. CPU Usage percentage and total seconds
  const usage = process.cpuUsage(lastCpuUsage);
  const hrTime = process.hrtime(lastCpuTime);
  lastCpuUsage = process.cpuUsage();
  lastCpuTime = process.hrtime();

  const elapsedMs = hrTime[0] * 1000 + hrTime[1] / 1e6;
  const userCpuPercent = (usage.user / 1000) / elapsedMs * 100;
  const systemCpuPercent = (usage.system / 1000) / elapsedMs * 100;
  const totalCpuPercent = userCpuPercent + systemCpuPercent;

  processCpuUsagePercent.set(totalCpuPercent);

}, 1000).unref();

// 5. Database & Redis Setup
const pgPool = new Pool({
  connectionString: process.env.DATABASE_URL || 'postgresql://postgres:postgres@postgres:5432/monitoring'
});

const redisClient = createClient({
  url: process.env.REDIS_URL || 'redis://redis:6379'
});

redisClient.on('error', err => logger.error(`Redis Client Error: ${err.message}`));

// Connect to Redis on startup
(async () => {
  logger.info('Connecting to Redis...');
  for (let i = 0; i < 5; i++) {
    try {
      await redisClient.connect();
      logger.info('Redis connection established successfully.');
      break;
    } catch (err) {
      logger.warn(`Redis connection attempt ${i + 1} failed: ${err.message}. Retrying in 2 seconds...`);
      await new Promise(resolve => setTimeout(resolve, 2000));
    }
  }
})();

// 6. Initialize Express App
const app = express();
const PORT = 8080;

// Global error simulation rate
let errorSimulationRate = 0;

// Middleware for Correlation ID and tracing context
app.use((req, res, next) => {
  const requestId = req.headers['x-request-id'] || require('crypto').randomUUID();
  res.setHeader('X-Request-ID', requestId);
  
  // Track active requests
  activeRequests.inc();
  
  asyncLocalStorage.run({ requestId }, () => {
    // Record start time
    const start = process.hrtime();
    
    // Log incoming request (skip health/metrics)
    if (req.path !== '/metrics' && req.path !== '/health') {
      logger.info(`Incoming request ${req.method} ${req.path}`);
    }

    // Intercept requests if Error Storm simulation is active
    if (errorSimulationRate > 0 && Math.random() * 100 < errorSimulationRate && req.path !== '/simulate/error' && req.path !== '/simulate/error/reset' && req.path !== '/metrics' && req.path !== '/health') {
      activeRequests.dec();
      httpErrorsTotal.inc();
      
      logger.error("ERROR NullReferenceException: Object reference not set to an instance of an object.\n    at Auth.authenticate (auth.js:45:12)\n    at process.processTicksAndRejections (node:internal/process/task_queues:95:5)");
      logger.error("ERROR Payment failed: Transaction declined by gateway.\n    at Payment.pay (payment.js:82:19)");
      logger.error("ERROR Internal Server Error: Failed to process order.\n    at Order.create (order.js:105:24)");

      const activeSpan = api.trace.getActiveSpan();
      if (activeSpan) {
        activeSpan.setStatus({ code: api.SpanStatusCode.ERROR, message: "Simulated Error Storm Exception" });
        activeSpan.recordException(new Error("Simulated Error Storm Exception"));
      }

      res.status(500).json({ error: 'Internal Server Error: simulated error storm exception' });
      return;
    }

    res.on('finish', () => {
      activeRequests.dec();
      const diff = process.hrtime(start);
      const duration = diff[0] + diff[1] / 1e9;
      
      if (req.path !== '/metrics' && req.path !== '/health') {
        logger.info(`Finished request ${req.method} ${req.path} | status=${res.statusCode} | duration=${duration.toFixed(4)}s`);
        
        httpRequestsTotal.inc({
          method: req.method,
          endpoint: req.path,
          status_code: res.statusCode.toString()
        });
        
        httpRequestDuration.observe(
          { method: req.method, endpoint: req.path },
          duration
        );
      }
    });

    next();
  });
});

// 7. Endpoints & Simulations

app.get('/health', (req, res) => {
  res.json({ status: 'ok' });
});

app.get('/metrics', async (req, res) => {
  res.set('Content-Type', client.register.contentType);
  res.end(await client.register.metrics());
});

// CPU Stress endpoint
app.get('/cpu-stress', (req, res) => {
  const duration = parseInt(req.query.duration || '10', 10);
  logger.info(`Running CPU stress simulation for ${duration} seconds`);
  
  const endTime = Date.now() + duration * 1000;
  while (Date.now() < endTime) {
    Math.random() * Math.random();
  }
  
  logger.info('CPU stress simulation finished');
  res.json({ status: 'success', message: `Ran CPU stress for ${duration} seconds` });
});

// Failure Mode 1 — CPU Saturation endpoint
app.get('/simulate/cpu', async (req, res) => {
  const duration = parseInt(req.query.duration || '10', 10);
  const totalMs = duration * 1000;
  
  logger.warn("WARN High CPU usage detected");
  logger.warn("CPU utilization 94%");
  logger.warn("Queue length increasing");
  logger.warn("Request processing delayed");
  logger.warn("Response time exceeded threshold");
  
  requestQueueLength.set(15);
  
  const spanConfigs = [
    { name: 'Auth Service', pct: 0.15 },
    { name: 'Database', pct: 0.25 },
    { name: 'Cache', pct: 0.10 },
    { name: 'Inventory', pct: 0.20 },
    { name: 'Payment', pct: 0.30 }
  ];
  
  const tracer = api.trace.getTracer('express-service');
  
  const runCpuLoop = (durationMs) => {
    const end = Date.now() + durationMs;
    while (Date.now() < end) {
      Math.random() * Math.random();
    }
  };
  
  for (const config of spanConfigs) {
    const spanMs = totalMs * config.pct;
    await tracer.startActiveSpan(config.name, async (span) => {
      runCpuLoop(spanMs);
      span.end();
    });
  }
  
  requestQueueLength.set(0);
  res.json({ status: 'success', message: `Simulated CPU Saturation for ${duration} seconds` });
});

// Memory Leak endpoint
const leakedMemory = [];

app.get('/memory-leak', (req, res) => {
  const chunks = parseInt(req.query.chunks || '1', 10);
  const sizeMb = parseInt(req.query.size_mb || '10', 10);
  logger.warn(`Memory leak simulation: allocating ${chunks} * ${sizeMb}MB`);
  
  for (let i = 0; i < chunks; i++) {
    leakedMemory.push(Buffer.alloc(sizeMb * 1024 * 1024, 'x'));
  }
  
  const totalAllocated = leakedMemory.length * sizeMb;
  logger.warn(`Current simulated leak total: ${totalAllocated}MB`);
  res.json({
    status: 'success',
    allocated_mb: chunks * sizeMb,
    total_simulated_leak_mb: totalAllocated
  });
});

app.get('/memory-leak/reset', (req, res) => {
  logger.info('Clearing simulated memory leak');
  leakedMemory.length = 0;
  if (global.gc) {
    global.gc();
  }
  res.json({ status: 'success', message: 'Leaked memory cleared' });
});

// Disk IO stress endpoint
app.get('/disk-io', (req, res) => {
  const duration = parseInt(req.query.duration || '10', 10);
  logger.info(`Running Disk IO stress simulation for ${duration} seconds`);
  
  const tempFile = path.join(logDir, `express-io-stress-${Date.now()}.tmp`);
  const chunk = Buffer.alloc(1024 * 1024, 'x'); // 1MB chunk
  const endTime = Date.now() + duration * 1000;
  
  try {
    while (Date.now() < endTime) {
      // Write 20MB
      for (let i = 0; i < 20; i++) {
        fs.writeFileSync(tempFile, chunk, { flag: 'a' });
      }
      // Read 20MB
      fs.readFileSync(tempFile);
      // Clean up
      fs.writeFileSync(tempFile, '');
    }
  } catch (err) {
    logger.error(`Disk IO stress failed: ${err.message}`);
  } finally {
    if (fs.existsSync(tempFile)) {
      fs.unlinkSync(tempFile);
    }
  }
  
  logger.info('Disk IO stress simulation finished');
  res.json({ status: 'success', message: `Executed heavy disk IO for ${duration} seconds` });
});

// Failure Mode 2 — Disk IO Saturation endpoint
app.get('/simulate/disk', async (req, res) => {
  const duration = parseInt(req.query.duration || '10', 10);
  const sizeMb = parseInt(req.query.size_mb || '50', 10);
  const totalMs = duration * 1000;
  
  logger.warn("WARN Disk IO high");
  logger.warn("Filesystem latency increasing");
  logger.warn("Write queue full");
  logger.warn("Read latency 350ms");
  logger.warn("Buffer waiting");
  
  diskQueueLength.set(8);
  filesystemUsagePercent.set(92);
  
  const chunk = Buffer.alloc(1024 * 1024, 'x'); // 1MB chunk
  const tempFile = path.join(logDir, `disk-io-${Date.now()}.tmp`);
  const endTime = Date.now() + totalMs;
  let totalRead = 0;
  let totalWrite = 0;
  const startIo = process.hrtime();
  
  const tracer = api.trace.getTracer('express-service');
  
  // Database spans slower
  await tracer.startActiveSpan('Database', async (span) => {
    await new Promise(resolve => setTimeout(resolve, 1500));
    span.end();
  });
  
  // File system spans slower (run I/O here)
  await tracer.startActiveSpan('File System', async (span) => {
    try {
      while (Date.now() < endTime) {
        for (let i = 0; i < sizeMb; i++) {
          fs.writeFileSync(tempFile, chunk);
          totalWrite += chunk.length;
        }
        fs.readFileSync(tempFile);
        totalRead += sizeMb * 1024 * 1024;
        fs.unlinkSync(tempFile);
      }
    } catch (err) {
      logger.error(`Disk IO error: ${err.message}`);
    }
    span.end();
  });
  
  // Cache unchanged (fast)
  await tracer.startActiveSpan('Cache', async (span) => {
    await new Promise(resolve => setTimeout(resolve, 5));
    span.end();
  });
  
  // Network unchanged (fast)
  await tracer.startActiveSpan('Network', async (span) => {
    await new Promise(resolve => setTimeout(resolve, 10));
    span.end();
  });
  
  const diffIo = process.hrtime(startIo);
  const ioDuration = diffIo[0] + diffIo[1] / 1e9;
  
  diskReadBytesTotal.inc(totalRead);
  diskWriteBytesTotal.inc(totalWrite);
  diskIoTimeSeconds.set(ioDuration);
  diskQueueLength.set(0);
  
  res.json({ status: 'success', message: `Simulated Disk IO Saturation for ${duration} seconds` });
});

// Error Storm endpoint
app.get('/error-storm', (req, res) => {
  const count = parseInt(req.query.count || '5', 10);
  logger.error(`Simulating error storm: logging ${count} mock errors`);
  for (let i = 0; i < count; i++) {
    const err = new Error(`Simulated exception ${i + 1} of ${count} in storm`);
    logger.error(err.stack);
  }
  
  res.status(500).json({ status: 'error', message: 'Internal Server Error: simulated error storm exception' });
});

// Failure Mode 3 — Error Storm Config endpoint
app.get('/simulate/error', (req, res) => {
  const rate = parseInt(req.query.rate || '100', 10);
  errorSimulationRate = rate;
  http5xxRate.set(rate);
  res.json({ status: 'success', message: `Error storm simulation configured at ${rate}% error rate` });
});

app.get('/simulate/error/reset', (req, res) => {
  errorSimulationRate = 0;
  http5xxRate.set(0);
  res.json({ status: 'success', message: 'Error storm simulation reset/disabled' });
});

// Slow API endpoint
app.get('/slow-api', (req, res) => {
  const delay = parseInt(req.query.delay || '5', 10);
  logger.info(`Running Slow API simulation: delaying response by ${delay} seconds`);
  setTimeout(() => {
    logger.info('Slow API delay finished');
    res.json({ status: 'success', delay_seconds: delay });
  }, delay * 1000);
});

// DB Stress endpoint: SELECT pg_sleep(duration)
app.get('/db-stress', async (req, res) => {
  const duration = parseInt(req.query.duration || '5', 10);
  logger.info(`Running DB stress simulation: running pg_sleep(${duration})`);
  
  try {
    await pgPool.query('SELECT pg_sleep($1)', [duration]);
    logger.info('DB stress query completed');
    res.json({ status: 'success', message: `DB pg_sleep execution for ${duration}s finished` });
  } catch (err) {
    logger.error(`DB stress failed: ${err.message}`);
    res.status(500).json({ status: 'error', error: err.message });
  }
});

// Propagation tracing endpoint (Express -> FastAPI -> DB/Redis)
app.get('/propagate-request', async (req, res) => {
  logger.info('Running propagate-request context trace flow');
  
  const store = asyncLocalStorage.getStore();
  const requestId = store ? store.requestId : '';
  
  try {
    const url = 'http://fastapi-service:8000/fastapi-db-redis';
    logger.info(`Calling downstream FastAPI service: ${url}`);
    
    // axios is instrumented, and propagates context headers. We also forward request-id.
    const response = await axios.get(url, {
      headers: {
        'x-request-id': requestId
      }
    });
    
    logger.info(`FastAPI downstream response code: ${response.status}`);
    res.json({
      status: 'success',
      service: 'express-service',
      downstream_response: response.data
    });
  } catch (err) {
    logger.error(`FastAPI propagation request failed: ${err.message}`);
    res.status(500).json({ status: 'error', error: err.message });
  }
});

// Webhook endpoint for Alertmanager alerts
app.post('/webhook/alerts', express.json(), (req, res) => {
  const alerts = req.body.alerts || [];
  for (const alert of alerts) {
    const alertname = alert.labels.alertname;
    const severity = alert.labels.severity;
    const status = alert.status.toUpperCase();
    const description = alert.annotations.description || '';
    
    let routedTo = 'Frontend/Node Platform Team';
    if (alertname.includes('Cpu') || alertname.includes('Latency') || alertname.includes('EventLoop')) {
      routedTo = 'Frontend/Node Platform Team';
    } else if (alertname.includes('Disk') || alertname.includes('Memory') || alertname.includes('Restarted')) {
      routedTo = 'Infrastructure/SRE Team';
    } else if (alertname.includes('Postgres') || alertname.includes('Db')) {
      routedTo = 'Database Administrator Team';
    } else if (alertname.includes('Http5xx') || alertname.includes('Error')) {
      routedTo = 'Backend Application Team';
    }
    
    logger.warn(`[AIOps-Routing] Incident "${alertname}" is ${status} (Severity: ${severity}). Automatically routed to: ${routedTo}. Details: ${description}`);
  }
  res.json({ status: 'received' });
});

// Start Server
app.listen(PORT, () => {
  logger.info(`Express Service listening on port ${PORT}`);
});
