import threading
import urllib.request
import time

URL = "http://localhost:8080/index.html"
CONCURRENT_REQUESTS = 100

def make_request(i):
    try:
        with urllib.request.urlopen(URL) as response:
            if response.status == 200:
                # print(f"Request {i}: Success")
                pass
            else:
                print(f"Request {i}: Status {response.status}")
    except Exception as e:
        print(f"Request {i}: Failed ({e})")

print(f"Starting stress test with {CONCURRENT_REQUESTS} threads...")
threads = []
start_time = time.time()

for i in range(CONCURRENT_REQUESTS):
    t = threading.Thread(target=make_request, args=(i,))
    threads.append(t)
    t.start()

for t in threads:
    t.join()

duration = time.time() - start_time
print(f"Finished {CONCURRENT_REQUESTS} requests in {duration:.4f} seconds.")
print(f"Requests per second: {CONCURRENT_REQUESTS / duration:.2f}")
