# Persistent Priority Queue

A production-grade, double-ended **Persistent Priority Queue** implemented in Python, supporting $O(\log N)$ min/max extractions, arbitrary item updates/deletions, and crash-resilient durability via Write-Ahead Logging (WAL) and optional PostgreSQL relational storage.

---

## 📌 Project Overview

This project was built for the **SaralWeb SDE Interview Challenge**. It implements a complete double-ended priority queue module that guarantees data durability across system restarts, process crashes, and concurrent multi-threaded workloads.

### Core Supported Operations

| Operation | Method Signature | Time Complexity | Description |
| :--- | :--- | :--- | :--- |
| **Insert** | `insert(item_id, priority, value=None)` | $O(\log N)$ | Inserts an item with specified priority and payload. |
| **Extract Min** | `extract_min()` | $O(\log N)$ | Removes and returns the item with lowest priority number. |
| **Extract Max** | `extract_max()` | $O(\log N)$ | Removes and returns the item with highest priority number. |
| **Peek** | `peek()` / `peek_min()` / `peek_max()` | $O(1)$ | Returns minimum or maximum item without removal. |
| **Update** | `update(item_id, new_priority, new_value=None)` | $O(\log N)$ | Updates priority and/or value of an existing item. |
| **Delete** | `delete(item_id)` | $O(\log N)$ | Removes an arbitrary item by its unique identifier. |
| **Is Empty** | `is_empty()` | $O(1)$ | Checks whether the queue contains zero elements. |

---

## 🏗️ Architecture & Implementation Note

### 1. In-Memory Data Structure: Min-Max Heap with Hash Index Map

Standard binary heaps only support efficient extraction from one end ($O(\log N)$ for min, but $O(N)$ for max). To satisfy the requirement for **both `extract_min` and `extract_max`** efficiently, we implemented an in-memory **Min-Max Heap** (Atkinson et al., 1986):

- **Alternating Tree Levels**: In a binary tree stored as an array, levels alternate between *Min-levels* (even depth $0, 2, 4\dots$) and *Max-levels* (odd depth $1, 3, 5\dots$).
  - For any node $i$ on a min-level, $i$ is smaller than all nodes in its subtrees.
  - For any node $i$ on a max-level, $i$ is greater than all nodes in its subtrees.
- **$O(1)$ Peek**: Minimum element is always at index $0$ (the root). Maximum element is always the larger of indices $1$ and $2$.
- **$O(\log N)$ Updates and Deletions via Hash Index**: A hash table (`_pos: Dict[item_id, int]`) maintains the exact array index of every element. When an item is updated or deleted, we look up its index in $O(1)$, swap it with the last element, and restore the Min-Max invariant via `push_up` and `trickle_down` in $O(\log N)$ time, avoiding linear $O(N)$ table scans.
- **FIFO Tie-Breaking**: Equal priority elements are ordered deterministically using monotonic timestamps.

```
                  [ 1 ] (Min level 0 - Root is Global Min)
                /       \
         [ 90 ]           [ 85 ] (Max level 1 - Max is max(L, R))
        /      \         /      \
     [ 10 ]   [ 12 ]   [ 8 ]   [ 15 ] (Min level 2)
```

---

### 2. Durability & Persistence Engine

#### A. File-based Storage (Default, Zero-Dependency)
- **Append-Only Write-Ahead Log (WAL)**: All state-mutating operations (`INSERT`, `UPDATE`, `DELETE`, `EXTRACT_MIN`, `EXTRACT_MAX`, `CLEAR`) are formatted and appended to an active `.wal` file.
- **CRC32 Checksum Verification**: Every WAL line is prefixed with a 32-bit CRC checksum (`<crc32>:<json_payload>`). On replay, corrupted entries or torn writes are detected immediately.
- **Atomic Snapshot Compaction (Checkpointing)**: When the WAL exceeds a configurable operation threshold (e.g., 1,000 ops), an atomic snapshot of current in-memory state is written to `.snapshot.json.tmp` and swapped via `os.replace` (atomic POSIX/Windows rename), and the WAL is truncated.
- **Crash Recovery**: On initialization, the queue loads the latest atomic snapshot (if present), then replays subsequent WAL records sequentially.
- **Thread Safety**: All operations are guarded by a re-entrant mutex (`threading.RLock`).

#### B. Relational PostgreSQL Backend (ACID Relational Storage)
- Supports persistent storage using a PostgreSQL table with B-Tree indices on `(priority ASC, created_at ASC)` and `(priority DESC, created_at ASC)`.
- Concurrent multi-worker support with atomic transactions and row-level locking (`FOR UPDATE SKIP LOCKED`).

---

## 🌍 Real-World Use Cases for Priority Queues

Priority queues are fundamental data structures across system engineering, infrastructure, algorithms, and business applications:

### 1. Workforce Management & Dispatch Systems (e.g., SaralWeb)
- **Shift & Task Allocation**: Assign incoming client tasks or emergency coverage shifts dynamically, prioritizing by worker qualification score, seniority, distance, or SLA deadline.
- **Attendance & Compliance Anomaly Escalation**: Flag labor law violations (e.g. maximum overtime exceeded, minimum wage shortfall, missed check-ins) and prioritize remediation queues by legal severity and proximity to payroll cut-off.

### 2. Operating System & Process Scheduling
- **CPU Task Schedulers**: Multi-level feedback queues and Completely Fair Schedulers (CFS) use priority queues (red-black trees / heaps) to schedule runnable threads according to nice values and dynamic runtime budgets.
- **Real-Time Earliest Deadline First (EDF)**: In embedded and real-time OS, tasks with the earliest impending deadlines are prioritized for CPU execution.

### 3. Network Traffic Shaping & Quality of Service (QoS)
- **Weighted Fair Queuing (WFQ)**: High-priority traffic (such as VoIP calls, real-time video streaming, and DNS queries) is prioritized ahead of bulk file downloads (FTP/HTTP) to minimize jitter and packet loss.

### 4. Graph & Pathfinding Algorithms
- **Dijkstra's Shortest Path & Prim's MST**: Priority queues retrieve the next minimum-weight frontier vertex in $O(E \log V)$ time.
- **A* Search Algorithm**: Game engines and GPS navigation systems maintain an open set prioritized by $f(n) = g(n) + h(n)$ to find optimal routes rapidly.

### 5. Discrete Event Simulation Engines
- **Time-Ordered Event Dispatchers**: Physics engines, financial market simulations, and logistics models queue simulated events by timestamp, extracting and advancing simulated time to the next nearest event.

### 6. Data Compression (Huffman Coding)
- Building optimal prefix-free trees by repeatedly extracting the two lowest-frequency character nodes and combining them until a single tree remains.

---

## 🚀 Quick Start & Usage

### 1. Requirements
- Python 3.8+ (No third-party packages required for file-based mode).
- *(Optional)* `psycopg2-binary` if using the PostgreSQL backend.

### 2. Basic Python Usage

```python
from module import PersistentPriorityQueue

# Initialize persistent queue (stores WAL & snapshots in ./pq_data)
pq = PersistentPriorityQueue(storage_type="file", storage_dir="./my_pq_storage")

# 1. Insert elements
pq.insert("task_1", priority=10.0, value={"action": "send_email"})
pq.insert("task_2", priority=1.0, value={"action": "emergency_shutdown"})
pq.insert("task_3", priority=5.0, value={"action": "sync_inventory"})

# 2. Peek at highest/lowest priority
print(pq.peek())       # -> PriorityQueueItem(id='task_2', priority=1.0, ...)
print(pq.peek_max())   # -> PriorityQueueItem(id='task_1', priority=10.0, ...)

# 3. Update priority
pq.update("task_1", new_priority=0.5, new_value={"action": "send_urgent_alert"})

# 4. Extract min and max
print(pq.extract_min()) # -> PriorityQueueItem(id='task_1', priority=0.5)
print(pq.extract_max()) # -> PriorityQueueItem(id='task_3', priority=5.0)

# 5. Delete specific item
pq.delete("task_2")

# 6. Check status
print(pq.is_empty()) # -> True

pq.close()
```

---

## 🧪 Running Tests & Benchmarks

### Run Unit Tests
```bash
python -m unittest test_module.py -v
```

### Run Performance Benchmarks
```bash
python benchmark.py
```

**Benchmark Results on Modern CPU:**
- In-Memory Insert Throughput: **~266,000 ops/sec**
- In-Memory Peek Throughput: **~3,700,000 ops/sec**
- In-Memory Extract Throughput: **~36,000 ops/sec**
- Persistent File Storage (WAL + CRC32): **~15,000 ops/sec**

### Run Interactive CLI Demo
```bash
python demo.py
```

---

## 📁 Repository Structure

```
.
├── module.py            # Primary implementation (MinMaxHeap, File & Postgres backends)
├── test_module.py       # Comprehensive unit, fuzz, persistence, and concurrency tests
├── benchmark.py         # Performance and throughput measurement script
├── demo.py              # Interactive command-line demonstration interface
└── README.md            # Architecture notes, complexity analysis, and use cases
```

---

## 📬 Submission Details
- **Candidate Submission**: SDE Assignment - Aug 2026
- **Email**: `careers@saralweb.com`
- **Main Implementation File**: [`module.py`](file:///f:/assignmentt/module.py)
