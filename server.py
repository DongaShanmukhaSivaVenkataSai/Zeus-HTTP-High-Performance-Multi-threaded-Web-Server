import socket
import os
import argparse
import time
import mimetypes
import gzip
import hashlib
import signal
import sys
import threading
import json
from collections import deque, OrderedDict
from datetime import datetime
from email.utils import formatdate

# Configuration Defaults
DEFAULT_HOST = '0.0.0.0'
DEFAULT_PORT = 8080
DEFAULT_WORKERS = 20
PUBLIC_DIR = os.path.join(os.path.dirname(__file__), 'public')

# ==========================================
# 🧠 OS CONCEPT: MANUAL THREAD POOL
# Demonstrates: Synchronization (Locks, Conditions), Producer-Consumer
# ==========================================
class ThreadPool:
    def __init__(self, num_threads):
        self.tasks = deque()
        self.condition = threading.Condition()
        self.workers = []
        self.running = True
        self.active_workers = 0
        self.target_threads = num_threads
        self.peak_queue = 0

        for _ in range(num_threads):
            t = threading.Thread(target=self.worker_loop)
            t.daemon = True
            t.start()
            self.workers.append(t)

    def add_task(self, func, *args, **kwargs):
        with self.condition:
            self.tasks.append((func, args, kwargs))
            if len(self.tasks) > self.peak_queue:
                self.peak_queue = len(self.tasks)
            self.condition.notify()  # Wake up one sleeping worker

    def set_worker_count(self, new_count):
        """Dynamically scale the worker pool up or down."""
        new_count = max(1, min(100, int(new_count)))
        with self.condition:
            current_count = len(self.workers)
            self.target_threads = new_count
            
            if new_count > current_count:
                for _ in range(new_count - current_count):
                    t = threading.Thread(target=self.worker_loop)
                    t.daemon = True
                    t.start()
                    self.workers.append(t)
            elif new_count < current_count:
                # Wake up sleeping workers to gracefully exit
                self.condition.notify_all()
            return len(self.workers)

    def reset_peak_queue(self):
        with self.condition:
            self.peak_queue = len(self.tasks)

    def worker_loop(self):
        current_thread = threading.current_thread()
        while self.running:
            with self.condition:
                while not self.tasks and self.running:
                    # Thread pool scaling down: exit thread if excess
                    if len(self.workers) > self.target_threads:
                        if current_thread in self.workers:
                            self.workers.remove(current_thread)
                        return
                    self.condition.wait()  # Sleep until notified
                
                if not self.running and not self.tasks:
                    return
                
                if len(self.workers) > self.target_threads and not self.tasks:
                    if current_thread in self.workers:
                        self.workers.remove(current_thread)
                    return

                # Get task
                func, args, kwargs = self.tasks.popleft()
                self.active_workers += 1
            
            # Execute outside lock to allow concurrency
            try:
                func(*args, **kwargs)
            except Exception as e:
                print(f"❌ [WORKER ERROR] {e}")
            finally:
                with self.condition:
                    self.active_workers -= 1

    def get_stats(self):
        with self.condition:
            busy = self.active_workers
            total = len(self.workers)
            return {
                "total_threads": total,
                "busy_threads": busy,
                "idle_threads": max(0, total - busy),
                "queued_tasks": len(self.tasks),
                "peak_queued_tasks": self.peak_queue
            }

    def shutdown(self):
        self.running = False
        with self.condition:
            self.condition.notify_all()  # Wake up all to exit

# ==========================================
# 🧠 OS CONCEPT: LRU CACHE
# Demonstrates: Memory Management, Paging Algorithms, Reader-Writer Synchronization
# ==========================================
class LRUCache:
    def __init__(self, capacity=100):
        self.cache = OrderedDict()
        self.capacity = capacity
        self.lock = threading.Lock()
        self.hits = 0
        self.misses = 0

    def get(self, key):
        with self.lock:
            if key not in self.cache:
                self.misses += 1
                return None
            self.hits += 1
            self.cache.move_to_end(key)  # Mark as recently used
            return self.cache[key]

    def put(self, key, value):
        with self.lock:
            if key in self.cache:
                self.cache.move_to_end(key)
            self.cache[key] = value
            if len(self.cache) > self.capacity:
                self.cache.popitem(last=False)  # Evict least recently used (FIFO order in OrderedDict)

    def get_stats(self):
        with self.lock:
            total_lookups = self.hits + self.misses
            hit_ratio = round((self.hits / total_lookups * 100), 1) if total_lookups > 0 else 0.0
            return {
                "capacity": self.capacity,
                "size": len(self.cache),
                "hits": self.hits,
                "misses": self.misses,
                "hit_ratio": hit_ratio,
                "cached_items": [os.path.basename(k) for k in self.cache.keys()]
            }

# Global Cache Instance
file_cache = LRUCache(capacity=50)

class ZeusHTTPServer:
    def __init__(self, host=DEFAULT_HOST, port=DEFAULT_PORT, workers=DEFAULT_WORKERS, public_dir=PUBLIC_DIR):
        self.host = host
        self.port = port
        self.public_dir = public_dir
        self.server_socket = None
        # Using our manual ThreadPool instead of ThreadPoolExecutor
        self.thread_pool = ThreadPool(num_threads=workers)
        self.running = True
        self.start_time = time.time()
        self.total_requests = 0
        self.stats_lock = threading.Lock()

    def start(self):
        """Starts the server and listens for connections."""
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        
        try:
            self.server_socket.bind((self.host, self.port))
            self.server_socket.listen(100)
            print(f"⚡ [ZEUS HTTP] Server started on http://{self.host}:{self.port}")
            print(f"📂 Serving files from: {self.public_dir}")
            print(f"🧠 OS Features: Manual ThreadPool ({self.thread_pool.workers[0].daemon}) & LRU Cache Active")
            print("Press Ctrl+C to stop.")

            while self.running:
                try:
                    client_socket, client_address = self.server_socket.accept()
                    # Submit to our manual pool
                    self.thread_pool.add_task(self.handle_client, client_socket, client_address)
                except OSError:
                    break
                except Exception as e:
                    print(f"❌ [ACCEPT ERROR] {e}")

        except KeyboardInterrupt:
            self.stop()
        finally:
            self.stop()

    def stop(self):
        """Stops the server gracefully."""
        self.running = False
        if self.server_socket:
            self.server_socket.close()
        self.thread_pool.shutdown()
        print("\n🛑 Server stopped.")
        sys.exit(0)

    def handle_client(self, client_socket, client_address):
        """Handles a client connection with Keep-Alive support."""
        client_socket.settimeout(5)
        try:
            while True:
                request_data = b""
                try:
                    while b"\r\n\r\n" not in request_data:
                        chunk = client_socket.recv(4096)
                        if not chunk:
                            return
                        request_data += chunk
                except socket.timeout:
                    return 
                
                if not request_data:
                    break

                # Parse headers
                header_end = request_data.find(b"\r\n\r\n")
                if header_end == -1:
                    break 
                
                header_part = request_data[:header_end].decode('utf-8', errors='ignore')
                headers = {}
                lines = header_part.splitlines()
                if not lines:
                    break
                request_line = lines[0]
                for line in lines[1:]:
                    if ':' in line:
                        key, value = line.split(':', 1)
                        headers[key.strip().lower()] = value.strip()

                parts = request_line.split()
                if len(parts) >= 2:
                    method, path = parts[0], parts[1]
                    clean_path = path.split('?')[0]
                    # Only increment user traffic (ignore internal telemetry/api requests)
                    if not clean_path.startswith('/api/'):
                        with self.stats_lock:
                            self.total_requests += 1
                    self.handle_request(client_socket, method, path, headers)
                
                if headers.get('connection', '').lower() == 'close':
                    break
                
        except Exception:
            pass
        finally:
            client_socket.close()

    def handle_request(self, client_socket, method, path, headers):
        if method not in ('GET', 'POST'):
            self.send_error(client_socket, 405, "Method Not Allowed")
            return

        clean_path = path.split('?')[0]
        query = path.split('?', 1)[1] if '?' in path else ''

        # ⏱️ Simulated processing delay (allows visual demonstration of worker busy states & queuing)
        if 'delay=' in query:
            try:
                for param in query.split('&'):
                    if param.startswith('delay='):
                        delay_ms = min(500, max(0, int(param.split('=')[1])))
                        if delay_ms > 0:
                            time.sleep(delay_ms / 1000.0)
                        break
            except Exception:
                pass

        # ⚙️ Worker Pool dynamic scaling endpoint
        if clean_path == '/api/workers':
            count = None
            for param in query.split('&'):
                if param.startswith('count='):
                    try:
                        count = int(param.split('=')[1])
                    except ValueError:
                        pass
            
            if count is not None and count > 0:
                new_count = self.thread_pool.set_worker_count(count)
                res_payload = json.dumps({"success": True, "workers": new_count}).encode('utf-8')
                status_code = "200 OK"
            else:
                res_payload = json.dumps({"error": "Invalid worker count"}).encode('utf-8')
                status_code = "400 Bad Request"

            response_headers = [
                f"HTTP/1.1 {status_code}",
                "Content-Type: application/json",
                f"Content-Length: {len(res_payload)}",
                "Cache-Control: no-cache, no-store, must-revalidate",
                "Access-Control-Allow-Origin: *",
                "Connection: keep-alive",
                "\r\n"
            ]
            client_socket.sendall("\r\n".join(response_headers).encode('utf-8') + res_payload)
            return

        # 🔄 Reset peak queue depth endpoint
        if clean_path == '/api/reset-peak':
            self.thread_pool.reset_peak_queue()
            res_payload = json.dumps({"success": True, "peak_queue": self.thread_pool.peak_queue}).encode('utf-8')
            response_headers = [
                "HTTP/1.1 200 OK",
                "Content-Type: application/json",
                f"Content-Length: {len(res_payload)}",
                "Cache-Control: no-cache, no-store, must-revalidate",
                "Access-Control-Allow-Origin: *",
                "Connection: keep-alive",
                "\r\n"
            ]
            client_socket.sendall("\r\n".join(response_headers).encode('utf-8') + res_payload)
            return

        # 📊 Telemetry API endpoint
        if clean_path == '/api/stats':
            uptime_seconds = int(time.time() - self.start_time)
            mins, secs = divmod(uptime_seconds, 60)
            hours, mins = divmod(mins, 60)
            days, hours = divmod(hours, 24)
            if days > 0:
                uptime_str = f"{days}d {hours}h {mins}m {secs}s"
            elif hours > 0:
                uptime_str = f"{hours}h {mins}m {secs}s"
            elif mins > 0:
                uptime_str = f"{mins}m {secs}s"
            else:
                uptime_str = f"{secs}s"

            with self.stats_lock:
                req_count = self.total_requests

            stats = {
                "server": {
                    "status": "online",
                    "uptime": uptime_str,
                    "uptime_seconds": uptime_seconds,
                    "total_requests": req_count,
                    "host": self.host,
                    "port": self.port,
                    "python_version": sys.version.split()[0]
                },
                "thread_pool": self.thread_pool.get_stats(),
                "lru_cache": file_cache.get_stats()
            }
            body = json.dumps(stats, indent=2).encode('utf-8')
            response_headers = [
                "HTTP/1.1 200 OK",
                "Content-Type: application/json",
                f"Content-Length: {len(body)}",
                "Cache-Control: no-cache, no-store, must-revalidate",
                "Access-Control-Allow-Origin: *",
                "Connection: keep-alive",
                "\r\n"
            ]
            client_socket.sendall("\r\n".join(response_headers).encode('utf-8') + body)
            return

        if clean_path == '/':
            clean_path = '/index.html'

        safe_path = os.path.normpath(clean_path).lstrip('\\/')
        file_path = os.path.join(self.public_dir, safe_path)
        
        if not os.path.commonprefix([os.path.abspath(file_path), os.path.abspath(self.public_dir)]) == os.path.abspath(self.public_dir):
             self.send_error(client_socket, 403, "Forbidden")
             return

        if not os.path.exists(file_path) or not os.path.isfile(file_path):
            self.send_error(client_socket, 404, "Not Found")
            return

        # 🧠 CHECK LRU CACHE FIRST
        cached_data = file_cache.get(file_path)
        
        if cached_data:
            # print(f"⚡ [CACHE HIT] {safe_path}")
            content, last_modified, etag, mime_type = cached_data
        else:
            # print(f"🐢 [DISK READ] {safe_path}")
            try:
                with open(file_path, 'rb') as f:
                    content = f.read()
                
                mime_type, _ = mimetypes.guess_type(file_path)
                mime_type = mime_type or 'application/octet-stream'
                file_stat = os.stat(file_path)
                last_modified = formatdate(file_stat.st_mtime, usegmt=True)
                etag = hashlib.md5(content).hexdigest()

                # Store in Cache
                file_cache.put(file_path, (content, last_modified, etag, mime_type))
            except Exception as e:
                print(f"Error serving file: {e}")
                self.send_error(client_socket, 500, "Internal Server Error")
                return

        # Smart Caching (304 Not Modified)
        if headers.get('if-none-match') == etag or headers.get('if-modified-since') == last_modified:
            response = "HTTP/1.1 304 Not Modified\r\n\r\n"
            client_socket.sendall(response.encode('utf-8'))
            return

        # Gzip Compression
        encoding = None
        if 'gzip' in headers.get('accept-encoding', ''):
            # Dynamic compression for now (could also cache compressed version)
            content = gzip.compress(content)
            encoding = 'gzip'

        # Send Headers
        response_headers = [
            "HTTP/1.1 200 OK",
            f"Content-Type: {mime_type}",
            f"Content-Length: {len(content)}",
            f"Last-Modified: {last_modified}",
            f"ETag: {etag}",
            "Connection: keep-alive"
        ]
        
        if encoding:
            response_headers.append(f"Content-Encoding: {encoding}")
        
        response_headers.append("\r\n")
        client_socket.sendall("\r\n".join(response_headers).encode('utf-8') + content)

    def send_error(self, client_socket, status_code, message):
        response = f"HTTP/1.1 {status_code} {message}\r\nContent-Type: text/plain\r\nContent-Length: {len(message)}\r\nConnection: close\r\n\r\n{message}"
        try:
            client_socket.sendall(response.encode('utf-8'))
        except:
            pass

if __name__ == "__main__":
    if not os.path.exists(PUBLIC_DIR):
        os.makedirs(PUBLIC_DIR)
        with open(os.path.join(PUBLIC_DIR, 'index.html'), 'w') as f:
            f.write("<h1>Zeus HTTP</h1><p>Running with Manual ThreadPool & LRU Cache</p>")

    parser = argparse.ArgumentParser(description="Zeus HTTP Server")
    parser.add_argument('--host', type=str, default=DEFAULT_HOST, help='Host to serve on')
    parser.add_argument('--port', type=int, default=DEFAULT_PORT, help='Port to serve on')
    parser.add_argument('--workers', type=int, default=DEFAULT_WORKERS, help='Number of threads')
    args = parser.parse_args()

    server = ZeusHTTPServer(host=args.host, port=args.port, workers=args.workers)
    server.start()
