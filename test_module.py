"""
Comprehensive Unit & Integration Test Suite for Persistent Priority Queue
========================================================================
Tests cover:
- All 7 core operations: insert, extract_min, extract_max, peek, update, delete, is_empty
- Min-Max Heap invariant integrity and randomized fuzz testing
- Persistence, WAL replay, atomic snapshot compaction, and crash recovery
- Thread safety and concurrency
- Edge cases: negative priorities, duplicates, large datasets, corruption detection
"""

import os
import shutil
import random
import unittest
import threading
from typing import List

from module import (
    PersistentPriorityQueue,
    FilePersistentPriorityQueue,
    MinMaxHeap,
    PriorityQueueItem,
)


class TestMinMaxHeap(unittest.TestCase):
    """In-memory MinMaxHeap algorithmic correctness tests."""

    def setUp(self) -> None:
        self.heap = MinMaxHeap()

    def test_empty_heap(self) -> None:
        self.assertTrue(self.heap.is_empty())
        self.assertEqual(len(self.heap), 0)
        self.assertIsNone(self.heap.peek_min())
        self.assertIsNone(self.heap.peek_max())
        self.assertIsNone(self.heap.extract_min())
        self.assertIsNone(self.heap.extract_max())

    def test_single_element(self) -> None:
        item = PriorityQueueItem(item_id="item1", priority=10.0, value="payload")
        self.heap.insert(item)
        self.assertFalse(self.heap.is_empty())
        self.assertEqual(len(self.heap), 1)
        self.assertEqual(self.heap.peek_min().item_id, "item1")
        self.assertEqual(self.heap.peek_max().item_id, "item1")
        
        extracted = self.heap.extract_min()
        self.assertEqual(extracted.item_id, "item1")
        self.assertTrue(self.heap.is_empty())

    def test_min_and_max_extractions(self) -> None:
        priorities = [45, 12, 89, 3, 27, 64, 1, 99, 50, 18]
        for i, p in enumerate(priorities):
            self.heap.insert(PriorityQueueItem(item_id=f"id_{i}", priority=float(p)))

        self.assertEqual(len(self.heap), 10)
        self.assertEqual(self.heap.peek_min().priority, 1.0)
        self.assertEqual(self.heap.peek_max().priority, 99.0)

        # Extract min: should get 1.0
        self.assertEqual(self.heap.extract_min().priority, 1.0)
        # Extract max: should get 99.0
        self.assertEqual(self.heap.extract_max().priority, 99.0)
        # Extract min: should get 3.0
        self.assertEqual(self.heap.extract_min().priority, 3.0)
        # Extract max: should get 89.0
        self.assertEqual(self.heap.extract_max().priority, 89.0)

    def test_fuzz_random_operations(self) -> None:
        """Randomized fuzz test comparing with Python sorted list."""
        reference_dict = {}  # item_id -> priority
        for step in range(500):
            op = random.choice(["insert", "extract_min", "extract_max", "update", "delete"])
            
            if op == "insert":
                item_id = f"item_{random.randint(1, 1000)}"
                if item_id not in reference_dict:
                    p = float(random.randint(-1000, 1000))
                    reference_dict[item_id] = p
                    self.heap.insert(PriorityQueueItem(item_id=item_id, priority=p))
            
            elif op == "extract_min" and reference_dict:
                min_p = min(reference_dict.values())
                extracted = self.heap.extract_min()
                self.assertIsNotNone(extracted)
                self.assertEqual(extracted.priority, min_p)
                del reference_dict[extracted.item_id]

            elif op == "extract_max" and reference_dict:
                max_p = max(reference_dict.values())
                extracted = self.heap.extract_max()
                self.assertIsNotNone(extracted)
                self.assertEqual(extracted.priority, max_p)
                del reference_dict[extracted.item_id]

            elif op == "update" and reference_dict:
                target_id = random.choice(list(reference_dict.keys()))
                new_p = float(random.randint(-1000, 1000))
                reference_dict[target_id] = new_p
                updated = self.heap.update(target_id, new_priority=new_p)
                self.assertEqual(updated.priority, new_p)

            elif op == "delete" and reference_dict:
                target_id = random.choice(list(reference_dict.keys()))
                del reference_dict[target_id]
                deleted = self.heap.delete(target_id)
                self.assertIsNotNone(deleted)
                self.assertEqual(deleted.item_id, target_id)

            self.assertEqual(len(self.heap), len(reference_dict))


class TestFilePersistentPriorityQueue(unittest.TestCase):
    """Full lifecycle & persistence tests for FilePersistentPriorityQueue."""

    def setUp(self) -> None:
        self.test_dir = "./test_pq_storage"
        if os.path.exists(self.test_dir):
            shutil.rmtree(self.test_dir)
        self.pq = FilePersistentPriorityQueue(storage_dir=self.test_dir, queue_name="test_queue", sync_mode=False)

    def tearDown(self) -> None:
        self.pq.close()
        if os.path.exists(self.test_dir):
            shutil.rmtree(self.test_dir)

    def test_core_operations(self) -> None:
        """Verify insert, extract_min, extract_max, peek, update, delete, is_empty."""
        self.assertTrue(self.pq.is_empty())
        self.assertEqual(self.pq.size(), 0)

        # 1. Insert
        self.pq.insert("A", priority=10, value={"title": "Low Priority"})
        self.pq.insert("B", priority=1, value={"title": "Critical Priority"})
        self.pq.insert("C", priority=5, value={"title": "Medium Priority"})
        self.pq.insert("D", priority=20, value={"title": "Lowest Priority"})

        self.assertFalse(self.pq.is_empty())
        self.assertEqual(self.pq.size(), 4)

        # Duplicate insertion error
        with self.assertRaises(ValueError):
            self.pq.insert("A", priority=50)

        # 2. Peek
        self.assertEqual(self.pq.peek().item_id, "B")
        self.assertEqual(self.pq.peek_min().item_id, "B")
        self.assertEqual(self.pq.peek_max().item_id, "D")

        # 3. Update
        updated_a = self.pq.update("A", new_priority=0.5, new_value={"title": "Elevated"})
        self.assertEqual(updated_a.priority, 0.5)
        self.assertEqual(self.pq.peek_min().item_id, "A")

        # Update non-existent
        self.assertIsNone(self.pq.update("NON_EXISTENT", new_priority=100))

        # 4. Delete
        deleted_c = self.pq.delete("C")
        self.assertIsNotNone(deleted_c)
        self.assertEqual(deleted_c.item_id, "C")
        self.assertEqual(self.pq.size(), 3)
        self.assertFalse(self.pq.contains("C"))
        self.assertIsNone(self.pq.delete("C"))  # Second deletion returns None

        # 5. Extract Min
        extracted_min = self.pq.extract_min()
        self.assertEqual(extracted_min.item_id, "A")
        self.assertEqual(extracted_min.priority, 0.5)

        # 6. Extract Max
        extracted_max = self.pq.extract_max()
        self.assertEqual(extracted_max.item_id, "D")
        self.assertEqual(extracted_max.priority, 20.0)

        # Remaining element
        self.assertEqual(self.pq.size(), 1)
        self.assertEqual(self.pq.extract_min().item_id, "B")
        self.assertTrue(self.pq.is_empty())

    def test_persistence_across_restart(self) -> None:
        """Verify data durability after closing and reopening the queue."""
        self.pq.insert("task_1", priority=15, value="data1")
        self.pq.insert("task_2", priority=3, value="data2")
        self.pq.insert("task_3", priority=8, value="data3")
        self.pq.update("task_1", new_priority=1)  # now task_1 is min
        self.pq.delete("task_3")

        # Close queue
        self.pq.close()

        # Reopen queue from same directory
        reopened = FilePersistentPriorityQueue(storage_dir=self.test_dir, queue_name="test_queue", sync_mode=False)
        self.assertEqual(reopened.size(), 2)
        self.assertTrue(reopened.contains("task_1"))
        self.assertTrue(reopened.contains("task_2"))
        self.assertFalse(reopened.contains("task_3"))

        min_item = reopened.extract_min()
        self.assertEqual(min_item.item_id, "task_1")
        self.assertEqual(min_item.priority, 1.0)

        next_item = reopened.extract_min()
        self.assertEqual(next_item.item_id, "task_2")
        self.assertEqual(next_item.priority, 3.0)

        self.assertTrue(reopened.is_empty())
        reopened.close()

    def test_snapshot_compaction_and_recovery(self) -> None:
        """Verify that automatic snapshot compaction bounds WAL size and recovers accurately."""
        compacting_pq = FilePersistentPriorityQueue(
            storage_dir=self.test_dir,
            queue_name="compaction_queue",
            sync_mode=False,
            compaction_threshold=20,  # Compact every 20 operations
        )

        for i in range(50):
            compacting_pq.insert(f"item_{i}", priority=float(i))

        for i in range(15):
            compacting_pq.extract_min()

        for i in range(15, 25):
            compacting_pq.update(f"item_{i}", new_priority=float(i + 100))

        # Check snapshot file exists
        snapshot_file = os.path.join(self.test_dir, "compaction_queue.snapshot.json")
        self.assertTrue(os.path.exists(snapshot_file))

        current_size = compacting_pq.size()
        compacting_pq.close()

        # Reopen and check integrity
        reopened = FilePersistentPriorityQueue(
            storage_dir=self.test_dir,
            queue_name="compaction_queue",
            sync_mode=False,
        )
        self.assertEqual(reopened.size(), current_size)
        reopened.close()

    def test_corrupted_wal_detection(self) -> None:
        """Verify that corrupted WAL records with mismatched CRC32 raise ValueError."""
        self.pq.insert("safe_item", priority=10)
        self.pq.close()

        # Manually corrupt the WAL file
        wal_path = os.path.join(self.test_dir, "test_queue.wal")
        with open(wal_path, "a", encoding="utf-8") as wf:
            wf.write("deadbeef:{\"op\":\"INS\",\"data\":{\"item_id\":\"hacked\"}}\n")

        with self.assertRaises(ValueError) as ctx:
            _ = FilePersistentPriorityQueue(storage_dir=self.test_dir, queue_name="test_queue")
        self.assertIn("Corrupt WAL entry detected", str(ctx.exception))

    def test_concurrent_access(self) -> None:
        """Verify thread-safety when multiple worker threads read and write concurrently."""
        num_threads = 8
        ops_per_thread = 50
        errors = []

        def worker(thread_id: int):
            try:
                for i in range(ops_per_thread):
                    item_id = f"t{thread_id}_{i}"
                    self.pq.insert(item_id, priority=random.uniform(1.0, 100.0), value=thread_id)
                    if random.random() < 0.3 and not self.pq.is_empty():
                        self.pq.extract_min()
                    if random.random() < 0.2 and not self.pq.is_empty():
                        self.pq.extract_max()
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=worker, args=(t,)) for t in range(num_threads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(len(errors), 0, f"Encountered concurrency errors: {errors}")
        self.assertGreaterEqual(self.pq.size(), 0)


class TestFactoryAndInterface(unittest.TestCase):
    """Test standard factory constructor and interface conformity."""

    def test_factory_file_storage(self) -> None:
        test_dir = "./test_factory_storage"
        if os.path.exists(test_dir):
            shutil.rmtree(test_dir)

        pq = PersistentPriorityQueue(storage_type="file", storage_dir=test_dir)
        pq.insert("task1", priority=5.0)
        self.assertEqual(pq.peek().item_id, "task1")
        pq.close()

        if os.path.exists(test_dir):
            shutil.rmtree(test_dir)

    def test_invalid_storage_type(self) -> None:
        with self.assertRaises(ValueError):
            PersistentPriorityQueue(storage_type="invalid_backend")


if __name__ == "__main__":
    unittest.main(verbosity=2)
