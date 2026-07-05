import urllib.request
import time
import random

endpoints = [
    "http://localhost:8080/propagate-request",
    "http://localhost:8080/health",
    "http://localhost:8000/fastapi-db-redis",
    "http://localhost:8080/slow-api?delay=1",
    "http://localhost:8000/slow-api?delay=1",
    "http://localhost:8080/error-storm?count=1",
    "http://localhost:8000/fastapi-db-redis?key=user_session&val=active",
]

print("Starting background load generator...")
print("Press Ctrl+C to stop.")

try:
    while True:
        url = random.choice(endpoints)
        print(f"[{time.strftime('%H:%M:%S')}] Requesting: {url}")
        try:
            with urllib.request.urlopen(url, timeout=10) as response:
                response.read()
        except Exception as e:
            print(f"[{time.strftime('%H:%M:%S')}] Request failed: {e}")
        
        # Sleep for a random interval between 0.5 and 2.0 seconds
        time.sleep(random.uniform(0.5, 2.0))
except KeyboardInterrupt:
    print("Load generator stopped.")
