"""
Performance Benchmark for Persistent Priority Queue
===================================================
Measures throughput (operations/sec) for:
- Insertions
- Updates
- Peeks
- Min/Max Extractions
- Deletions
Across memory-only MinMaxHeap and FilePersistentPriorityQueue with WAL logging.
"""

import os
import time
import shutil
import random
from module import MinMaxHeap, FilePersistentPriorityQueue, PriorityQueueItem


def benchmark_min_max_heap(num_operations: int = 10000) -> None:
    print(f"\n=======================================================")
    print(f" 1. IN-MEMORY MIN-MAX HEAP BENCHMARK ({num_operations:,} items)")
    print(f"=======================================================")
    heap = MinMaxHeap()

    # 1. Insertions
    start_time = time.perf_counter()
    for i in range(num_operations):
        p = random.uniform(1.0, 10000.0)
        heap.insert(PriorityQueueItem(item_id=f"item_{i}", priority=p, value=i))
    insert_duration = time.perf_counter() - start_time
    print(f"  [INSERT]     {num_operations:,} items in {insert_duration:.4f}s ({num_operations / insert_duration:,.0f} ops/sec)")

    # 2. Peeks
    start_time = time.perf_counter()
    for _ in range(num_operations):
        _ = heap.peek_min()
        _ = heap.peek_max()
    peek_duration = time.perf_counter() - start_time
    print(f"  [PEEK]       {num_operations * 2:,} peeks in {peek_duration:.4f}s ({(num_operations * 2) / peek_duration:,.0f} ops/sec)")

    # 3. Updates
    start_time = time.perf_counter()
    for i in range(0, num_operations, 2):
        new_p = random.uniform(1.0, 10000.0)
        heap.update(f"item_{i}", new_priority=new_p)
    update_duration = time.perf_counter() - start_time
    print(f"  [UPDATE]     {num_operations // 2:,} updates in {update_duration:.4f}s ({(num_operations // 2) / update_duration:,.0f} ops/sec)")

    # 4. Extract Min & Max interleaved
    start_time = time.perf_counter()
    extracted = 0
    while not heap.is_empty():
        if extracted % 2 == 0:
            heap.extract_min()
        else:
            heap.extract_max()
        extracted += 1
    extract_duration = time.perf_counter() - start_time
    print(f"  [EXTRACT]    {extracted:,} extractions in {extract_duration:.4f}s ({extracted / extract_duration:,.0f} ops/sec)")


def benchmark_file_persistent_pq(num_operations: int = 5000) -> None:
    bench_dir = "./bench_pq_storage"
    if os.path.exists(bench_dir):
        shutil.rmtree(bench_dir)

    print(f"\n=======================================================")
    print(f" 2. FILE PERSISTENT PRIORITY QUEUE BENCHMARK ({num_operations:,} items)")
    print(f"    (Append-Only WAL + CRC32 + OS Buffering)")
    print(f"=======================================================")
    pq = FilePersistentPriorityQueue(storage_dir=bench_dir, queue_name="bench_queue", sync_mode=False, compaction_threshold=2000)

    # 1. Insertions with WAL
    start_time = time.perf_counter()
    for i in range(num_operations):
        p = random.uniform(1.0, 10000.0)
        pq.insert(f"item_{i}", priority=p, value={"payload": i})
    insert_duration = time.perf_counter() - start_time
    print(f"  [INSERT + WAL]  {num_operations:,} items in {insert_duration:.4f}s ({num_operations / insert_duration:,.0f} ops/sec)")

    # 2. Updates with WAL
    start_time = time.perf_counter()
    for i in range(0, num_operations, 2):
        new_p = random.uniform(1.0, 10000.0)
        pq.update(f"item_{i}", new_priority=new_p)
    update_duration = time.perf_counter() - start_time
    print(f"  [UPDATE + WAL]  {num_operations // 2:,} updates in {update_duration:.4f}s ({(num_operations // 2) / update_duration:,.0f} ops/sec)")

    # 3. Extractions with WAL
    start_time = time.perf_counter()
    extracted = 0
    while not pq.is_empty():
        if extracted % 2 == 0:
            pq.extract_min()
        else:
            pq.extract_max()
        extracted += 1
    extract_duration = time.perf_counter() - start_time
    print(f"  [EXTRACT + WAL] {extracted:,} extractions in {extract_duration:.4f}s ({extracted / extract_duration:,.0f} ops/sec)")

    pq.close()
    if os.path.exists(bench_dir):
        shutil.rmtree(bench_dir)


if __name__ == "__main__":
    benchmark_min_max_heap(num_operations=20000)
    benchmark_file_persistent_pq(num_operations=10000)
    print("\nBenchmark completed successfully!")
