import requests
import time
import statistics
import concurrent.futures

SYNC_URL = "http://127.0.0.1:5001/submit"
KAFKA_URL = "http://127.0.0.1:5002/submit"
NUM_REQUESTS = 50

def send_request(url, payload):
    start = time.time()
    try:
        response = requests.post(url, json=payload)
        end = time.time()
        return (end - start) * 1000, response.status_code
    except Exception as e:
        return None, str(e)

def run_benchmark(name, url):
    print(f"\n--- Benchmarking {name} ---")
    times = []
    payloads = [{"id": i, "product": "test-item"} for i in range(NUM_REQUESTS)]
    
    start_total = time.time()
    
    # We use ThreadPoolExecutor to simulate concurrent users
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
        futures = [executor.submit(send_request, url, p) for p in payloads]
        for future in concurrent.futures.as_completed(futures):
            res_time, status = future.result()
            if res_time:
                times.append(res_time)
    
    end_total = time.time()
    
    if not times:
        print(f"Failed to get results for {name}")
        return

    avg_time = statistics.mean(times)
    min_time = min(times)
    max_time = max(times)
    total_duration = end_total - start_total
    rps = NUM_REQUESTS / total_duration

    print(f"Total Requests: {NUM_REQUESTS}")
    print(f"Average Response Time: {avg_time:.2f} ms")
    print(f"Min Response Time: {min_time:.2f} ms")
    print(f"Max Response Time: {max_time:.2f} ms")
    print(f"Total Time: {total_duration:.2f} seconds")
    print(f"Requests Per Second: {rps:.2f}")

if __name__ == "__main__":
    print("Waiting a moment to ensure services are ready...")
    time.sleep(2)
    
    print("Starting Comparison...")
    
    # Run Sync Benchmark
    try:
        run_benchmark("Synchronous API (Wait for DB + Email)", SYNC_URL)
    except Exception as e:
        print(f"Sync API failed: {e}")

    # Run Kafka Benchmark
    try:
        run_benchmark("Kafka API (Async Processing)", KAFKA_URL)
    except Exception as e:
        print(f"Kafka API failed: {e}")
