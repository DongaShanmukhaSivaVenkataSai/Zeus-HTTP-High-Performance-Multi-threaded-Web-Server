# ⚡ Zeus HTTP:  Python Web Server

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

A high-performance, multi-threaded HTTP/1.1 web server built from scratch in Python. No external frameworks (Flask/Django) used. 

**Wait, another web server?** 
No! This project is designed specifically to demonstrate **Advanced Operating System Concepts** by manually implementing core mechanisms like **Thread Pools** (Synchronization) and **LRU Caches** (Memory Management) instead of relying on high-level abstractions.

## 🚀 Features

*   **Manual Thread Pool (Synchronization):**
    *   Implements a custom `ThreadPool` class using `threading.Condition`.
    *   Demonstrates the **Producer-Consumer** pattern with a task queue and worker threads.
    *   Handles **Race Conditions** and ensures thread safety without `concurrent.futures`.
*   **LRU Cache (Memory Management):**
    *   Implements a Least Recently Used (LRU) eviction policy using `OrderedDict`.
    *   Uses `threading.Lock` (Reader-Writer) to synchronize access to shared memory.
    *   Significantly reduces disk I/O by serving hot files from RAM.
*   **High-Performance I/O:**
    *   **Keep-Alive:** Maintains persistent TCP connections.
    *   **Gzip Compression:** Reduces payload size by ~70%.
    *   **Smart Caching:** `ETag` and `304 Not Modified` support.
*   **Security:**
    *   Path sanitization (prevents Directory Traversal).
    *   Request timeouts (mitigates Slowloris attacks).

## 🏗️ Architecture

```mermaid
graph TD
    Client[Browser/Client] -->|HTTP Request| Server[Main Server Thread]
    Server -->|Accept| Queue[Task Queue]
    
    subgraph "Manual Thread Pool"
        Queue -->|Notify| Worker1[Worker Thread 1]
        Queue -->|Notify| Worker2[Worker Thread 2]
        Queue -->|Notify| WorkerN[Worker Thread N]
    end
    
    Worker1 -->|Read| Cache{"LRU Cache<br>(RAM)"}
    
    Cache -->|Hit| Response[Send Response]
    Cache -->|Miss| Disk[("File System")]
    Disk -->|Read| Cache
    Cache -->Response
    Response -->|HTTP Response| Client
```

## 🛠️ Usage

### Quick Start
Run the server with default settings (Port 8080, 20 Threads):
```bash
python server.py
```

### Advanced Usage
Customize port and worker threads via command-line arguments:
```bash
python server.py --port 9090 --workers 50
```

### Verification
The project includes verification scripts to test capabilities:

1.  **Functional Verification:**
    ```bash
    python verify.py
    ```
    *Checks Gzip, Keep-Alive, and Caching headers.*

2.  **Stress Testing:**
    ```bash
    python stress_test.py
    ```
    *Simulates 100 concurrent users to test thread safety and stability.*

## 📚 OS Concepts Code Map

| Concept | Implementation in Code |
| :--- | :--- |
| **Monitors / Condition Variables** | `class ThreadPool` (uses `threading.Condition`) |
| **Producer-Consumer Problem** | `ThreadPool.add_task` (Produce) vs `worker_loop` (Consume) |
| **Critical Sections (Mutex)** | `class LRUCache` (uses `threading.Lock`) |
| **Page Replacement (LRU)** | `LRUCache.put` (evicts oldest item when full) |
| **Socket IPC** | `socket.socket`, `bind`, `listen`, `accept` |
| **File Descriptors** | `open(file, 'rb')` |

## 📂 Project Structure
```
.
├── public/             # Directory for static files (HTML, CSS, JS)
├── server.py           # Main server implementation (Class-based)
├── stress_test.py      # Concurrency stress testing script
├── verify.py           # Feature verification script
└── README.md           # Project documentation
```

## 📝 License
MIT
