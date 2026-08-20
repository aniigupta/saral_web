"""
Persistent Priority Queue Module
=================================
A high-performance, double-ended persistent priority queue implementation in Python.

Supports:
- insert(item_id, priority, value)
- extract_min()
- extract_max()
- peek() / peek_min() / peek_max()
- update(item_id, new_priority, new_value)
- delete(item_id)
- is_empty()

Underlying Architectures:
1. File-based Persistence:
   - In-memory Double-Ended Priority Queue (Min-Max Heap) with O(1) peek and O(log N) insert/extract/update/delete.
   - Hash-map position indexing for O(1) item location and O(log N) arbitrary item updates and deletions.
   - Append-Only Write-Ahead Log (WAL) with CRC32 integrity checksums.
   - Atomic Snapshot Compaction (checkpointing) to bound disk space and recovery time.
   - Crash-resilient ACID-compliant replay on initialization.
   - Thread-safe concurrency via re-entrant mutex (threading.RLock).

2. PostgreSQL Backend:
   - Relational persistence using PostgreSQL B-Tree indexing on (priority, created_at).
   - Atomic row-level locking (FOR UPDATE) for concurrent multi-worker safety.

Author: SDE Candidate
Assignment: Implementing a Persistent Priority Queue (SaralWeb)
"""

from __future__ import annotations

import os
import json
import time
import zlib
import threading
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple, Union


# ============================================================================
# Data Models
# ============================================================================

@dataclass
class PriorityQueueItem:
    """
    Represents an element in the Priority Queue.
    
    Attributes:
        item_id: Unique identifier for the item.
        priority: Priority value (numerical; lower values indicate higher priority in min-heap context).
        value: Optional arbitrary payload associated with the item.
        timestamp: Monotonic/Epoch timestamp of creation/insertion for FIFO tie-breaking.
    """
    item_id: Any
    priority: float
    value: Any = None
    timestamp: float = field(default_factory=time.time)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "item_id": self.item_id,
            "priority": self.priority,
            "value": self.value,
            "timestamp": self.timestamp,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> PriorityQueueItem:
        return cls(
            item_id=data["item_id"],
            priority=float(data["priority"]),
            value=data.get("value"),
            timestamp=float(data.get("timestamp", time.time())),
        )

    def __repr__(self) -> str:
        return f"PriorityQueueItem(id={self.item_id!r}, priority={self.priority}, value={self.value!r})"


# ============================================================================
# In-Memory Double-Ended Priority Queue (Min-Max Heap with Hash Indexing)
# ============================================================================

class MinMaxHeap:
    """
    In-memory Min-Max Heap providing O(1) peek_min/peek_max and O(log N)
    insert, extract_min, extract_max, update, and delete.
    
    Maintains a hash map (_pos) mapping `item_id -> array index`
    to allow O(log N) arbitrary deletion and key updates instead of O(N).
    """

    def __init__(self) -> None:
        self._heap: List[PriorityQueueItem] = []
        self._pos: Dict[Any, int] = {}  # item_id -> index in _heap

    def __len__(self) -> int:
        return len(self._heap)

    def is_empty(self) -> bool:
        return len(self._heap) == 0

    def contains(self, item_id: Any) -> bool:
        return item_id in self._pos

    def get(self, item_id: Any) -> Optional[PriorityQueueItem]:
        idx = self._pos.get(item_id)
        if idx is not None:
            return self._heap[idx]
        return None

    def _is_min_level(self, index: int) -> bool:
        """
        Determines whether the given index is on a MIN level or a MAX level.
        Level number is floor(log2(index + 1)).
        Even levels are MIN levels, odd levels are MAX levels.
        """
        level = (index + 1).bit_length() - 1
        return (level % 2) == 0

    def _swap(self, i: int, j: int) -> None:
        self._heap[i], self._heap[j] = self._heap[j], self._heap[i]
        self._pos[self._heap[i].item_id] = i
        self._pos[self._heap[j].item_id] = j

    def _compare(self, item_a: PriorityQueueItem, item_b: PriorityQueueItem) -> int:
        """
        Compares two items.
        Returns:
            -1 if item_a has strictly higher priority (lower priority number, or earlier timestamp on tie)
             1 if item_a has strictly lower priority (higher priority number, or later timestamp on tie)
             0 if identical
        """
        if item_a.priority < item_b.priority:
            return -1
        elif item_a.priority > item_b.priority:
            return 1
        else:
            # FIFO tie breaking based on timestamp
            if item_a.timestamp < item_b.timestamp:
                return -1
            elif item_a.timestamp > item_b.timestamp:
                return 1
            return 0

    def _less_than(self, i: int, j: int) -> bool:
        return self._compare(self._heap[i], self._heap[j]) < 0

    def _greater_than(self, i: int, j: int) -> bool:
        return self._compare(self._heap[i], self._heap[j]) > 0

    # ----------------- Push Up (Sift Up) -----------------

    def _push_up_min(self, i: int) -> None:
        """Bubble up on min levels (checking grandparents)."""
        while i > 2:
            parent = (i - 1) // 2
            grandparent = (parent - 1) // 2
            if self._less_than(i, grandparent):
                self._swap(i, grandparent)
                i = grandparent
            else:
                break

    def _push_up_max(self, i: int) -> None:
        """Bubble up on max levels (checking grandparents)."""
        while i > 2:
            parent = (i - 1) // 2
            grandparent = (parent - 1) // 2
            if self._greater_than(i, grandparent):
                self._swap(i, grandparent)
                i = grandparent
            else:
                break

    def _push_up(self, i: int) -> None:
        if i == 0:
            return
        parent = (i - 1) // 2
        if self._is_min_level(i):
            if self._greater_than(i, parent):
                self._swap(i, parent)
                self._push_up_max(parent)
            else:
                self._push_up_min(i)
        else:
            if self._less_than(i, parent):
                self._swap(i, parent)
                self._push_up_min(parent)
            else:
                self._push_up_max(i)

    # ----------------- Trickle Down (Sift Down) -----------------

    def _get_children_and_grandchildren(self, i: int) -> List[int]:
        candidates = []
        n = len(self._heap)
        left = 2 * i + 1
        right = 2 * i + 2
        if left < n:
            candidates.append(left)
            # Left child's children (grandchildren of i)
            g1, g2 = 2 * left + 1, 2 * left + 2
            if g1 < n:
                candidates.append(g1)
            if g2 < n:
                candidates.append(g2)
        if right < n:
            candidates.append(right)
            # Right child's children (grandchildren of i)
            g3, g4 = 2 * right + 1, 2 * right + 2
            if g3 < n:
                candidates.append(g3)
            if g4 < n:
                candidates.append(g4)
        return candidates

    def _trickle_down_min(self, i: int) -> None:
        while True:
            descendants = self._get_children_and_grandchildren(i)
            if not descendants:
                break
            # Find descendant with smallest value
            m = descendants[0]
            for d in descendants[1:]:
                if self._less_than(d, m):
                    m = d

            # If m is a grandchild
            if m > 2 * i + 2:
                if self._less_than(m, i):
                    self._swap(m, i)
                    parent_m = (m - 1) // 2
                    if self._greater_than(m, parent_m):
                        self._swap(m, parent_m)
                    i = m
                else:
                    break
            else:
                # m is a child
                if self._less_than(m, i):
                    self._swap(m, i)
                break

    def _trickle_down_max(self, i: int) -> None:
        while True:
            descendants = self._get_children_and_grandchildren(i)
            if not descendants:
                break
            # Find descendant with largest value
            m = descendants[0]
            for d in descendants[1:]:
                if self._greater_than(d, m):
                    m = d

            # If m is a grandchild
            if m > 2 * i + 2:
                if self._greater_than(m, i):
                    self._swap(m, i)
                    parent_m = (m - 1) // 2
                    if self._less_than(m, parent_m):
                        self._swap(m, parent_m)
                    i = m
                else:
                    break
            else:
                # m is a child
                if self._greater_than(m, i):
                    self._swap(m, i)
                break

    def _trickle_down(self, i: int) -> None:
        if self._is_min_level(i):
            self._trickle_down_min(i)
        else:
            self._trickle_down_max(i)

    # ----------------- Core Operations -----------------

    def insert(self, item: PriorityQueueItem) -> None:
        """Inserts an item into the Min-Max heap."""
        if item.item_id in self._pos:
            raise ValueError(f"Item with id '{item.item_id}' already exists in queue.")
        idx = len(self._heap)
        self._heap.append(item)
        self._pos[item.item_id] = idx
        self._push_up(idx)

    def peek_min(self) -> Optional[PriorityQueueItem]:
        """Returns the minimum element (O(1)) without removing it."""
        if not self._heap:
            return None
        return self._heap[0]

    def peek_max(self) -> Optional[PriorityQueueItem]:
        """Returns the maximum element (O(1)) without removing it."""
        n = len(self._heap)
        if n == 0:
            return None
        if n == 1:
            return self._heap[0]
        if n == 2:
            return self._heap[1]
        return self._heap[1] if self._greater_than(1, 2) else self._heap[2]

    def _get_max_index(self) -> int:
        n = len(self._heap)
        if n == 0:
            return -1
        if n == 1:
            return 0
        if n == 2:
            return 1
        return 1 if self._greater_than(1, 2) else 2

    def extract_min(self) -> Optional[PriorityQueueItem]:
        """Removes and returns the minimum element (O(log N))."""
        if not self._heap:
            return None
        min_item = self._heap[0]
        self._delete_at(0)
        return min_item

    def extract_max(self) -> Optional[PriorityQueueItem]:
        """Removes and returns the maximum element (O(log N))."""
        if not self._heap:
            return None
        max_idx = self._get_max_index()
        max_item = self._heap[max_idx]
        self._delete_at(max_idx)
        return max_item

    def _delete_at(self, idx: int) -> Optional[PriorityQueueItem]:
        n = len(self._heap)
        if idx < 0 or idx >= n:
            return None
        removed_item = self._heap[idx]
        last_item = self._heap.pop()
        del self._pos[removed_item.item_id]

        if idx < len(self._heap):
            self._heap[idx] = last_item
            self._pos[last_item.item_id] = idx
            # Rebalance element at idx: first push up, then trickle down
            self._push_up(idx)
            self._trickle_down(idx)
        return removed_item

    def delete(self, item_id: Any) -> Optional[PriorityQueueItem]:
        """Deletes an item by its identifier (O(log N))."""
        idx = self._pos.get(item_id)
        if idx is None:
            return None
        return self._delete_at(idx)

    def update(self, item_id: Any, new_priority: float, new_value: Any = None) -> Optional[PriorityQueueItem]:
        """Updates priority and/or value of an item (O(log N))."""
        idx = self._pos.get(item_id)
        if idx is None:
            return None
        item = self._heap[idx]
        item.priority = float(new_priority)
        if new_value is not None:
            item.value = new_value
        item.timestamp = time.time()

        # Rebalance item position
        self._push_up(idx)
        self._trickle_down(idx)
        return item

    def all_items(self) -> List[PriorityQueueItem]:
        """Returns a copy of all items in current heap."""
        return list(self._heap)

    def clear(self) -> None:
        self._heap.clear()
        self._pos.clear()


# ============================================================================
# Abstract Base Class for Persistent Priority Queue
# ============================================================================

class AbstractPersistentPriorityQueue(ABC):
    """Abstract Interface defining required Priority Queue operations."""

    @abstractmethod
    def insert(self, item_id: Any, priority: float, value: Any = None) -> PriorityQueueItem:
        """Inserts a new item with given priority and optional value."""
        pass

    @abstractmethod
    def extract_min(self) -> Optional[PriorityQueueItem]:
        """Extracts and returns the item with minimum priority value."""
        pass

    @abstractmethod
    def extract_max(self) -> Optional[PriorityQueueItem]:
        """Extracts and returns the item with maximum priority value."""
        pass

    @abstractmethod
    def peek(self) -> Optional[PriorityQueueItem]:
        """Peeks top item (default: minimum priority)."""
        pass

    @abstractmethod
    def peek_min(self) -> Optional[PriorityQueueItem]:
        """Peeks minimum priority item without removing it."""
        pass

    @abstractmethod
    def peek_max(self) -> Optional[PriorityQueueItem]:
        """Peeks maximum priority item without removing it."""
        pass

    @abstractmethod
    def update(self, item_id: Any, new_priority: float, new_value: Any = None) -> Optional[PriorityQueueItem]:
        """Updates priority and optional payload of an existing item."""
        pass

    @abstractmethod
    def delete(self, item_id: Any) -> Optional[PriorityQueueItem]:
        """Deletes item by its ID."""
        pass

    @abstractmethod
    def is_empty(self) -> bool:
        """Returns True if the priority queue contains no items, False otherwise."""
        pass

    @abstractmethod
    def size(self) -> int:
        """Returns the number of elements in the queue."""
        pass

    @abstractmethod
    def close(self) -> None:
        """Flushes and safely closes storage resources."""
        pass


# ============================================================================
# File-Based Persistent Priority Queue Implementation (WAL + Snapshots)
# ============================================================================

class FilePersistentPriorityQueue(AbstractPersistentPriorityQueue):
    """
    Production-grade File-based Persistent Priority Queue.
    
    Features:
    - Write-Ahead Logging (WAL) with append-only semantics and CRC32 verification.
    - Automatic snapshot compaction to bound disk growth and restart latency.
    - Zero external dependencies (pure Python standard library).
    - Thread-safe synchronization via re-entrant lock.
    - Configurable fsync durability mode.
    """

    OP_INSERT = "INS"
    OP_UPDATE = "UPD"
    OP_DELETE = "DEL"
    OP_EXTRACT_MIN = "EXMIN"
    OP_EXTRACT_MAX = "EXMAX"
    OP_CLEAR = "CLR"

    def __init__(
        self,
        storage_dir: str = "./pq_data",
        queue_name: str = "default_queue",
        sync_mode: bool = True,
        compaction_threshold: int = 1000,
    ) -> None:
        """
        Initializes the File-based Persistent Priority Queue.

        Args:
            storage_dir: Directory where WAL and snapshot files will be stored.
            queue_name: Logical identifier for the queue file naming.
            sync_mode: If True, calls os.fsync on each write for maximum durability.
            compaction_threshold: Number of WAL operations before auto-compaction.
        """
        self.storage_dir = os.path.abspath(storage_dir)
        self.queue_name = queue_name
        self.sync_mode = sync_mode
        self.compaction_threshold = compaction_threshold

        os.makedirs(self.storage_dir, exist_ok=True)
        self.wal_path = os.path.join(self.storage_dir, f"{self.queue_name}.wal")
        self.snapshot_path = os.path.join(self.storage_dir, f"{self.queue_name}.snapshot.json")

        self._lock = threading.RLock()
        self._heap = MinMaxHeap()
        self._wal_file = None
        self._wal_op_count = 0

        # Recover state from disk
        self._recover()
        self._open_wal()

    def _open_wal(self) -> None:
        if self._wal_file is None or self._wal_file.closed:
            self._wal_file = open(self.wal_path, "a", encoding="utf-8")

    def _format_wal_record(self, op: str, data: Dict[str, Any]) -> str:
        payload = json.dumps({"op": op, "data": data, "t": time.time()}, separators=(",", ":"))
        checksum = zlib.crc32(payload.encode("utf-8"))
        return f"{checksum:08x}:{payload}\n"

    def _parse_wal_record(self, line: str) -> Optional[Dict[str, Any]]:
        line = line.strip()
        if not line or ":" not in line:
            return None
        chk_str, payload = line.split(":", 1)
        expected_chk = int(chk_str, 16)
        actual_chk = zlib.crc32(payload.encode("utf-8"))
        if expected_chk != actual_chk:
            raise ValueError(f"Corrupt WAL entry detected: checksum mismatch in '{line}'")
        return json.loads(payload)

    def _write_wal_entry(self, op: str, data: Dict[str, Any]) -> None:
        record = self._format_wal_record(op, data)
        self._wal_file.write(record)
        self._wal_file.flush()
        if self.sync_mode:
            os.fsync(self._wal_file.fileno())
        self._wal_op_count += 1

        if self._wal_op_count >= self.compaction_threshold:
            self._compact()

    def _recover(self) -> None:
        """Restores queue state from the latest snapshot and replays subsequent WAL records."""
        with self._lock:
            self._heap.clear()
            self._wal_op_count = 0

            # 1. Load Snapshot if present
            if os.path.exists(self.snapshot_path):
                try:
                    with open(self.snapshot_path, "r", encoding="utf-8") as sf:
                        snapshot_data = json.load(sf)
                        for item_dict in snapshot_data.get("items", []):
                            item = PriorityQueueItem.from_dict(item_dict)
                            self._heap.insert(item)
                except Exception as e:
                    # In case of partial/corrupt snapshot, try fallback
                    raise RuntimeError(f"Failed to load snapshot from {self.snapshot_path}: {e}")

            # 2. Replay WAL entries
            if os.path.exists(self.wal_path):
                with open(self.wal_path, "r", encoding="utf-8") as wf:
                    for line in wf:
                        record = self._parse_wal_record(line)
                        if not record:
                            continue
                        self._wal_op_count += 1
                        op = record["op"]
                        data = record["data"]

                        if op == self.OP_INSERT:
                            item = PriorityQueueItem.from_dict(data)
                            if self._heap.contains(item.item_id):
                                self._heap.delete(item.item_id)
                            self._heap.insert(item)
                        elif op == self.OP_UPDATE:
                            self._heap.update(
                                item_id=data["item_id"],
                                new_priority=data["priority"],
                                new_value=data.get("value"),
                            )
                        elif op == self.OP_DELETE:
                            self._heap.delete(data["item_id"])
                        elif op == self.OP_EXTRACT_MIN:
                            self._heap.extract_min()
                        elif op == self.OP_EXTRACT_MAX:
                            self._heap.extract_max()
                        elif op == self.OP_CLEAR:
                            self._heap.clear()

    def _compact(self) -> None:
        """
        Compacts storage by taking an atomic snapshot of the current state
        and truncating the Write-Ahead Log.
        """
        temp_snapshot_path = f"{self.snapshot_path}.tmp.{os.getpid()}"
        items_dict = [item.to_dict() for item in self._heap.all_items()]
        snapshot_payload = {
            "version": 1,
            "timestamp": time.time(),
            "items": items_dict,
        }

        # Write atomic snapshot
        with open(temp_snapshot_path, "w", encoding="utf-8") as sf:
            json.dump(snapshot_payload, sf, separators=(",", ":"))
            sf.flush()
            if self.sync_mode:
                os.fsync(sf.fileno())

        # Atomic rename to target snapshot file
        os.replace(temp_snapshot_path, self.snapshot_path)

        # Close and reset WAL file
        if self._wal_file and not self._wal_file.closed:
            self._wal_file.close()

        # Truncate WAL file
        with open(self.wal_path, "w", encoding="utf-8") as wf:
            wf.truncate(0)

        self._wal_op_count = 0
        self._open_wal()

    def compact(self) -> None:
        """Manually trigger a snapshot compaction."""
        with self._lock:
            self._compact()

    # ----------------- Core Priority Queue Operations -----------------

    def insert(self, item_id: Any, priority: float, value: Any = None) -> PriorityQueueItem:
        """
        Inserts a new item with the specified priority and optional value.
        
        Complexity: O(log N) in-memory + O(1) append to WAL.
        """
        with self._lock:
            if self._heap.contains(item_id):
                raise ValueError(f"Item '{item_id}' already exists in the priority queue.")

            item = PriorityQueueItem(item_id=item_id, priority=float(priority), value=value)
            self._write_wal_entry(self.OP_INSERT, item.to_dict())
            self._heap.insert(item)
            return item

    def extract_min(self) -> Optional[PriorityQueueItem]:
        """
        Removes and returns the item with the minimum priority value.
        
        Complexity: O(log N) in-memory + O(1) append to WAL.
        """
        with self._lock:
            if self._heap.is_empty():
                return None
            item = self._heap.extract_min()
            if item:
                self._write_wal_entry(self.OP_EXTRACT_MIN, {"item_id": item.item_id})
            return item

    def extract_max(self) -> Optional[PriorityQueueItem]:
        """
        Removes and returns the item with the maximum priority value.
        
        Complexity: O(log N) in-memory + O(1) append to WAL.
        """
        with self._lock:
            if self._heap.is_empty():
                return None
            item = self._heap.extract_max()
            if item:
                self._write_wal_entry(self.OP_EXTRACT_MAX, {"item_id": item.item_id})
            return item

    def peek(self) -> Optional[PriorityQueueItem]:
        """Peeks at the highest priority (minimum value) item without removing it. O(1)."""
        return self.peek_min()

    def peek_min(self) -> Optional[PriorityQueueItem]:
        """Peeks at the item with minimum priority value. O(1)."""
        with self._lock:
            return self._heap.peek_min()

    def peek_max(self) -> Optional[PriorityQueueItem]:
        """Peeks at the item with maximum priority value. O(1)."""
        with self._lock:
            return self._heap.peek_max()

    def update(self, item_id: Any, new_priority: float, new_value: Any = None) -> Optional[PriorityQueueItem]:
        """
        Updates the priority and/or value of an existing item.
        
        Complexity: O(log N) in-memory + O(1) append to WAL.
        """
        with self._lock:
            if not self._heap.contains(item_id):
                return None
            data = {"item_id": item_id, "priority": float(new_priority)}
            if new_value is not None:
                data["value"] = new_value
            self._write_wal_entry(self.OP_UPDATE, data)
            return self._heap.update(item_id, new_priority, new_value)

    def delete(self, item_id: Any) -> Optional[PriorityQueueItem]:
        """
        Deletes a specific item by its unique ID.
        
        Complexity: O(log N) in-memory + O(1) append to WAL.
        """
        with self._lock:
            if not self._heap.contains(item_id):
                return None
            self._write_wal_entry(self.OP_DELETE, {"item_id": item_id})
            return self._heap.delete(item_id)

    def is_empty(self) -> bool:
        """Returns True if the queue is empty, False otherwise. O(1)."""
        with self._lock:
            return self._heap.is_empty()

    def size(self) -> int:
        """Returns the total number of items currently in the queue. O(1)."""
        with self._lock:
            return len(self._heap)

    def contains(self, item_id: Any) -> bool:
        """Checks if an item exists in the queue. O(1)."""
        with self._lock:
            return self._heap.contains(item_id)

    def get(self, item_id: Any) -> Optional[PriorityQueueItem]:
        """Retrieves an item by ID without removing it. O(1)."""
        with self._lock:
            return self._heap.get(item_id)

    def clear(self) -> None:
        """Clears all items from the queue and records to WAL."""
        with self._lock:
            self._write_wal_entry(self.OP_CLEAR, {})
            self._heap.clear()

    def close(self) -> None:
        """Flushes buffers, performs a clean checkpoint, and closes open file descriptors."""
        with self._lock:
            if self._wal_file and not self._wal_file.closed:
                self._compact()
                self._wal_file.close()

    def __enter__(self) -> FilePersistentPriorityQueue:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def __len__(self) -> int:
        return self.size()

    def __repr__(self) -> str:
        return f"<FilePersistentPriorityQueue(name='{self.queue_name}', size={self.size()})>"


# ============================================================================
# PostgreSQL Persistent Priority Queue Implementation
# ============================================================================

class PostgresPersistentPriorityQueue(AbstractPersistentPriorityQueue):
    """
    Relational Database Persistent Priority Queue backed by PostgreSQL.
    
    Features:
    - ACID transaction guarantees.
    - PostgreSQL B-Tree indexed orderings on (priority, created_at).
    - Multi-process / distributed concurrency using CTEs & row-level locking.
    """

    def __init__(
        self,
        table_name: str = "persistent_priority_queue",
        connection_params: Optional[Dict[str, Any]] = None,
        connection_string: Optional[str] = None,
    ) -> None:
        """
        Initializes PostgreSQL Priority Queue backend.
        
        Requires `psycopg2` or `psycopg` to be installed.
        """
        try:
            import psycopg2
            import psycopg2.extras
            self._pg = psycopg2
            self._extras = psycopg2.extras
        except ImportError:
            try:
                import psycopg
                self._pg = psycopg
                self._extras = None
            except ImportError:
                raise ImportError(
                    "PostgreSQL backend requires 'psycopg2' or 'psycopg'. "
                    "Install it via: pip install psycopg2-binary"
                )

        self.table_name = table_name
        self.connection_params = connection_params or {}
        self.connection_string = connection_string

        if self.connection_string:
            self._conn = self._pg.connect(self.connection_string)
        else:
            self._conn = self._pg.connect(**self.connection_params)

        self._conn.autocommit = True
        self._init_schema()

    def _init_schema(self) -> None:
        with self._conn.cursor() as cur:
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {self.table_name} (
                    item_id VARCHAR(255) PRIMARY KEY,
                    priority DOUBLE PRECISION NOT NULL,
                    value JSONB,
                    created_at DOUBLE PRECISION NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_{self.table_name}_priority_asc 
                ON {self.table_name} (priority ASC, created_at ASC);

                CREATE INDEX IF NOT EXISTS idx_{self.table_name}_priority_desc 
                ON {self.table_name} (priority DESC, created_at ASC);
            """)

    def insert(self, item_id: Any, priority: float, value: Any = None) -> PriorityQueueItem:
        t = time.time()
        json_val = json.dumps(value) if value is not None else None
        query = f"""
            INSERT INTO {self.table_name} (item_id, priority, value, created_at)
            VALUES (%s, %s, %s::jsonb, %s)
            RETURNING item_id, priority, value, created_at;
        """
        with self._conn.cursor() as cur:
            cur.execute(query, (str(item_id), float(priority), json_val, t))
            row = cur.fetchone()
            val = json.loads(row[2]) if (row[2] is not None and isinstance(row[2], str)) else row[2]
            return PriorityQueueItem(item_id=row[0], priority=row[1], value=val, timestamp=row[3])

    def extract_min(self) -> Optional[PriorityQueueItem]:
        query = f"""
            WITH target AS (
                SELECT item_id
                FROM {self.table_name}
                ORDER BY priority ASC, created_at ASC
                LIMIT 1
                FOR UPDATE SKIP LOCKED
            )
            DELETE FROM {self.table_name}
            WHERE item_id = (SELECT item_id FROM target)
            RETURNING item_id, priority, value, created_at;
        """
        with self._conn.cursor() as cur:
            cur.execute(query)
            row = cur.fetchone()
            if not row:
                return None
            val = json.loads(row[2]) if (row[2] is not None and isinstance(row[2], str)) else row[2]
            return PriorityQueueItem(item_id=row[0], priority=row[1], value=val, timestamp=row[3])

    def extract_max(self) -> Optional[PriorityQueueItem]:
        query = f"""
            WITH target AS (
                SELECT item_id
                FROM {self.table_name}
                ORDER BY priority DESC, created_at ASC
                LIMIT 1
                FOR UPDATE SKIP LOCKED
            )
            DELETE FROM {self.table_name}
            WHERE item_id = (SELECT item_id FROM target)
            RETURNING item_id, priority, value, created_at;
        """
        with self._conn.cursor() as cur:
            cur.execute(query)
            row = cur.fetchone()
            if not row:
                return None
            val = json.loads(row[2]) if (row[2] is not None and isinstance(row[2], str)) else row[2]
            return PriorityQueueItem(item_id=row[0], priority=row[1], value=val, timestamp=row[3])

    def peek(self) -> Optional[PriorityQueueItem]:
        return self.peek_min()

    def peek_min(self) -> Optional[PriorityQueueItem]:
        query = f"""
            SELECT item_id, priority, value, created_at
            FROM {self.table_name}
            ORDER BY priority ASC, created_at ASC
            LIMIT 1;
        """
        with self._conn.cursor() as cur:
            cur.execute(query)
            row = cur.fetchone()
            if not row:
                return None
            val = json.loads(row[2]) if (row[2] is not None and isinstance(row[2], str)) else row[2]
            return PriorityQueueItem(item_id=row[0], priority=row[1], value=val, timestamp=row[3])

    def peek_max(self) -> Optional[PriorityQueueItem]:
        query = f"""
            SELECT item_id, priority, value, created_at
            FROM {self.table_name}
            ORDER BY priority DESC, created_at ASC
            LIMIT 1;
        """
        with self._conn.cursor() as cur:
            cur.execute(query)
            row = cur.fetchone()
            if not row:
                return None
            val = json.loads(row[2]) if (row[2] is not None and isinstance(row[2], str)) else row[2]
            return PriorityQueueItem(item_id=row[0], priority=row[1], value=val, timestamp=row[3])

    def update(self, item_id: Any, new_priority: float, new_value: Any = None) -> Optional[PriorityQueueItem]:
        t = time.time()
        if new_value is not None:
            json_val = json.dumps(new_value)
            query = f"""
                UPDATE {self.table_name}
                SET priority = %s, value = %s::jsonb, created_at = %s
                WHERE item_id = %s
                RETURNING item_id, priority, value, created_at;
            """
            params = (float(new_priority), json_val, t, str(item_id))
        else:
            query = f"""
                UPDATE {self.table_name}
                SET priority = %s, created_at = %s
                WHERE item_id = %s
                RETURNING item_id, priority, value, created_at;
            """
            params = (float(new_priority), t, str(item_id))

        with self._conn.cursor() as cur:
            cur.execute(query, params)
            row = cur.fetchone()
            if not row:
                return None
            val = json.loads(row[2]) if (row[2] is not None and isinstance(row[2], str)) else row[2]
            return PriorityQueueItem(item_id=row[0], priority=row[1], value=val, timestamp=row[3])

    def delete(self, item_id: Any) -> Optional[PriorityQueueItem]:
        query = f"""
            DELETE FROM {self.table_name}
            WHERE item_id = %s
            RETURNING item_id, priority, value, created_at;
        """
        with self._conn.cursor() as cur:
            cur.execute(query, (str(item_id),))
            row = cur.fetchone()
            if not row:
                return None
            val = json.loads(row[2]) if (row[2] is not None and isinstance(row[2], str)) else row[2]
            return PriorityQueueItem(item_id=row[0], priority=row[1], value=val, timestamp=row[3])

    def is_empty(self) -> bool:
        query = f"SELECT NOT EXISTS (SELECT 1 FROM {self.table_name} LIMIT 1);"
        with self._conn.cursor() as cur:
            cur.execute(query)
            return cur.fetchone()[0]

    def size(self) -> int:
        query = f"SELECT COUNT(*) FROM {self.table_name};"
        with self._conn.cursor() as cur:
            cur.execute(query)
            return cur.fetchone()[0]

    def close(self) -> None:
        if self._conn and not self._conn.closed:
            self._conn.close()


# ============================================================================
# Main Entry Point / Factory
# ============================================================================

def PersistentPriorityQueue(
    storage_type: str = "file",
    **kwargs: Any,
) -> AbstractPersistentPriorityQueue:
    """
    Factory creating a persistent priority queue instance.

    Args:
        storage_type: Either 'file' (default, zero external dependencies) or 'postgres'.
        **kwargs: Configuration parameters passed to the storage backend.

    Returns:
        An instance implementing AbstractPersistentPriorityQueue.
    """
    if storage_type.lower() == "file":
        return FilePersistentPriorityQueue(**kwargs)
    elif storage_type.lower() in ("postgres", "postgresql"):
        return PostgresPersistentPriorityQueue(**kwargs)
    else:
        raise ValueError(f"Unknown storage_type '{storage_type}'. Choose 'file' or 'postgres'.")


# Direct exports matching assignment requirement
__all__ = [
    "PersistentPriorityQueue",
    "FilePersistentPriorityQueue",
    "PostgresPersistentPriorityQueue",
    "MinMaxHeap",
    "PriorityQueueItem",
    "AbstractPersistentPriorityQueue",
]


if __name__ == "__main__":
    import shutil

    demo_dir = "./demo_pq_data"
    if os.path.exists(demo_dir):
        shutil.rmtree(demo_dir)

    print("=== Persistent Priority Queue Demo ===")
    pq = FilePersistentPriorityQueue(storage_dir=demo_dir, queue_name="demo")

    print("\n1. Inserting items:")
    pq.insert("task_low", priority=10, value={"job": "send_weekly_newsletter"})
    pq.insert("task_critical", priority=1, value={"job": "patch_security_vulnerability"})
    pq.insert("task_medium", priority=5, value={"job": "generate_daily_report"})
    pq.insert("task_bulk", priority=20, value={"job": "archive_old_logs"})
    print(f"Queue size: {pq.size()}")

    print("\n2. Peeking items:")
    print(f"Peek (default min): {pq.peek()}")
    print(f"Peek Max:           {pq.peek_max()}")

    print("\n3. Updating item priority:")
    updated = pq.update("task_low", new_priority=2, new_value={"job": "send_newsletter_expedited"})
    print(f"Updated task_low: {updated}")

    print("\n4. Extracting min and max:")
    print(f"Extract Min: {pq.extract_min()}")
    print(f"Extract Max: {pq.extract_max()}")

    print("\n5. Testing Persistence across restart:")
    pq.close()

    # Reopen queue from same directory
    reopened_pq = FilePersistentPriorityQueue(storage_dir=demo_dir, queue_name="demo")
    print(f"Reopened Queue size: {reopened_pq.size()}")
    while not reopened_pq.is_empty():
        print(f"Extracted: {reopened_pq.extract_min()}")

    print(f"Is empty now? {reopened_pq.is_empty()}")
    reopened_pq.close()

    # Cleanup demo files
    if os.path.exists(demo_dir):
        shutil.rmtree(demo_dir)
    print("\nDemo completed successfully!")
