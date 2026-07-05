import urllib.request
import urllib.error
import json
import time
import sys

FASTAPI_URL = "http://localhost:8000"
EXPRESS_URL = "http://localhost:8080"
PROMETHEUS_URL = "http://localhost:9090"
JAEGER_URL = "http://localhost:16686"
LOKI_URL = "http://localhost:3100"

def get(url):
    try:
        with urllib.request.urlopen(url, timeout=12) as response:
            return response.read().decode('utf-8'), response.status
    except urllib.error.HTTPError as e:
        return e.read().decode('utf-8'), e.code
    except Exception as e:
        return str(e), None

def post(url, data_dict):
    try:
        data_json = json.dumps(data_dict).encode('utf-8')
        req = urllib.request.Request(
            url, 
            data=data_json, 
            headers={'Content-Type': 'application/json'}
        )
        with urllib.request.urlopen(req, timeout=10) as response:
            return response.read().decode('utf-8'), response.status
    except urllib.error.HTTPError as e:
        return e.read().decode('utf-8'), e.code
    except Exception as e:
        return str(e), None

def trigger_failure(service, failure_type):
    base_url = FASTAPI_URL if service == "fastapi" else EXPRESS_URL
    url = f"{base_url}/{failure_type}"
    print(f"\n[+] Triggering '{failure_type}' on '{service}' (URL: {url})...")
    
    start_time = time.time()
    res, status = get(url)
    elapsed = time.time() - start_time
    
    print(f"[Status Code]: {status}")
    print(f"[Elapsed Time]: {elapsed:.2f} seconds")
    try:
        parsed_res = json.loads(res)
        print(f"[Response]: {json.dumps(parsed_res, indent=2)}")
    except:
        # print snippet if long text
        print(f"[Response]: {res[:300]}...")

def check_prometheus():
    print("\n[+] Checking Prometheus metrics endpoint connection...")
    res, status = get(f"{PROMETHEUS_URL}/api/v1/targets")
    if status == 200:
        try:
            data = json.loads(res)
            active_targets = data.get("data", {}).get("activeTargets", [])
            print(f"Prometheus is healthy! Found {len(active_targets)} active scrape targets:")
            for target in active_targets:
                job = target.get("labels", {}).get("job")
                health = target.get("health")
                url = target.get("scrapeUrl")
                print(f"  - Job: {job:<20} Health: {health:<10} URL: {url}")
        except Exception as e:
            print(f"Error parsing Prometheus response: {e}")
    else:
        print(f"Failed to query Prometheus. Status: {status}")

def check_jaeger():
    print("\n[+] Checking Jaeger for traces...")
    # Get services list
    res, status = get(f"{JAEGER_URL}/api/services")
    if status == 200:
        try:
            data = json.loads(res)
            services = data.get("data", [])
            print(f"Jaeger is healthy! Found instrumented services: {services}")
        except Exception as e:
            print(f"Error parsing Jaeger response: {e}")
    else:
        print(f"Failed to query Jaeger. Status: {status}")

def check_loki():
    print("\n[+] Checking Loki for logs...")
    query = '{job="app-logs"}'
    encoded_query = urllib.parse.quote(query)
    res, status = get(f"{LOKI_URL}/loki/api/v1/query?query={encoded_query}")
    if status == 200:
        try:
            data = json.loads(res)
            streams = data.get("data", {}).get("result", [])
            log_count = sum(len(stream.get("values", [])) for stream in streams)
            print(f"Loki is healthy! Found {log_count} log entries under log stream {query}.")
            if log_count > 0:
                print("Latest log sample:")
                first_stream = streams[0]
                latest_log = first_stream.get("values", [])[0]
                print(f"  {latest_log[1]}")
        except Exception as e:
            print(f"Error parsing Loki response: {e}")
    else:
        print(f"Failed to query Loki. Status: {status}")

def print_help():
    print("""
Observability Verification Harness
Usage:
  python verify.py trigger [fastapi|express] [failure-type]
  python verify.py check [prometheus|jaeger|loki|all]

Failure Types:
  cpu-stress              Saturates CPU cores above 90%
  memory-leak             Continuously allocates memory to a global array
  disk-io                 Forces heavy disk file operations
  error-storm             Generates hundreds of exception logs and a 500 error
  slow-api                Adds a random latency delay of 3 to 8 seconds
  db-stress               Exhausts the database connection pool
  thread-pool-stress      Blocks concurrent backend execution channels
  network-stress          Initiates cross-service slow API request propagation
  propagate-request       (Express only) Propagates distributed span across Node -> Python -> DB

Check Types:
  prometheus              Verify scraping targets and statuses
  jaeger                  Verify trace collector state
  loki                    Verify log ingestion stream state
  all                     Verify all telemetry backends
""")

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print_help()
        sys.exit(1)
        
    action = sys.argv[1].lower()
    
    if action == "trigger":
        service = sys.argv[2].lower()
        failure = sys.argv[3].lower() if len(sys.argv) > 3 else "slow-api"
        if service not in ["fastapi", "express"]:
            print("Error: service must be 'fastapi' or 'express'")
            sys.exit(1)
        trigger_failure(service, failure)
        
    elif action == "check":
        check_type = sys.argv[2].lower()
        if check_type == "prometheus":
            check_prometheus()
        elif check_type == "jaeger":
            check_jaeger()
        elif check_type == "loki":
            check_loki()
        elif check_type == "all":
            check_prometheus()
            check_jaeger()
            check_loki()
        else:
            print("Error: unknown check type. Choose prometheus, jaeger, loki, or all.")
            sys.exit(1)
    else:
        print_help()
