"""
Interactive CLI and Demonstration Script for Persistent Priority Queue
======================================================================
Provides an interactive command-line interface and quick visual demonstration.
"""

import sys
import os
import shutil
from module import PersistentPriorityQueue, PriorityQueueItem


def run_interactive_cli() -> None:
    storage_dir = "./interactive_pq_data"
    print("=" * 65)
    print("    PERSISTENT PRIORITY QUEUE - INTERACTIVE CLI")
    print("=" * 65)
    print(f"Data storage directory: {os.path.abspath(storage_dir)}")
    print("\nCommands:")
    print("  1. insert <id> <priority> [value]")
    print("  2. extract_min")
    print("  3. extract_max")
    print("  4. peek")
    print("  5. peek_max")
    print("  6. update <id> <new_priority> [new_value]")
    print("  7. delete <id>")
    print("  8. is_empty")
    print("  9. size")
    print(" 10. list")
    print(" 11. compact")
    print(" 12. exit / quit")
    print("-" * 65)

    pq = PersistentPriorityQueue(storage_type="file", storage_dir=storage_dir, queue_name="interactive")

    try:
        while True:
            try:
                raw = input("\n[PQ] > ").strip()
            except (EOFError, KeyboardInterrupt):
                print("\nExiting...")
                break

            if not raw:
                continue

            parts = raw.split(maxsplit=3)
            cmd = parts[0].lower()

            if cmd in ("exit", "quit", "12"):
                break

            elif cmd in ("insert", "1"):
                if len(parts) < 3:
                    print("Usage: insert <id> <priority> [value]")
                    continue
                item_id = parts[1]
                try:
                    priority = float(parts[2])
                except ValueError:
                    print("Error: priority must be a number.")
                    continue
                val = parts[3] if len(parts) > 3 else None
                try:
                    item = pq.insert(item_id, priority, val)
                    print(f"-> Inserted: {item}")
                except ValueError as e:
                    print(f"-> Error: {e}")

            elif cmd in ("extract_min", "2"):
                item = pq.extract_min()
                print(f"-> Extracted Min: {item}" if item else "-> Queue is empty.")

            elif cmd in ("extract_max", "3"):
                item = pq.extract_max()
                print(f"-> Extracted Max: {item}" if item else "-> Queue is empty.")

            elif cmd in ("peek", "peek_min", "4"):
                item = pq.peek_min()
                print(f"-> Peek Min: {item}" if item else "-> Queue is empty.")

            elif cmd in ("peek_max", "5"):
                item = pq.peek_max()
                print(f"-> Peek Max: {item}" if item else "-> Queue is empty.")

            elif cmd in ("update", "6"):
                if len(parts) < 3:
                    print("Usage: update <id> <new_priority> [new_value]")
                    continue
                item_id = parts[1]
                try:
                    new_priority = float(parts[2])
                except ValueError:
                    print("Error: priority must be a number.")
                    continue
                val = parts[3] if len(parts) > 3 else None
                item = pq.update(item_id, new_priority, val)
                print(f"-> Updated: {item}" if item else f"-> Item '{item_id}' not found.")

            elif cmd in ("delete", "7"):
                if len(parts) < 2:
                    print("Usage: delete <id>")
                    continue
                item_id = parts[1]
                item = pq.delete(item_id)
                print(f"-> Deleted: {item}" if item else f"-> Item '{item_id}' not found.")

            elif cmd in ("is_empty", "8"):
                print(f"-> is_empty: {pq.is_empty()}")

            elif cmd in ("size", "9"):
                print(f"-> Total Items: {pq.size()}")

            elif cmd in ("list", "10"):
                if pq.is_empty():
                    print("-> Queue is currently empty.")
                else:
                    print(f"-> Current Items ({pq.size()} total):")
                    # Access underlying heap items copy
                    for itm in pq._heap.all_items():
                        print(f"    - ID: {itm.item_id:15} | Priority: {itm.priority:8.2f} | Value: {itm.value}")

            elif cmd in ("compact", "11"):
                pq.compact()
                print("-> Storage compacted into atomic snapshot & WAL reset.")

            else:
                print(f"Unknown command: '{cmd}'. Type 'list' or one of the numbered operations.")

    finally:
        pq.close()
        print("Queue closed safely. State is persisted on disk.")


if __name__ == "__main__":
    run_interactive_cli()
