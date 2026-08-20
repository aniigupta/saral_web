"""
Web Server for Persistent Priority Queue Dashboard
==================================================
A zero-dependency Python HTTP Server exposing a REST API and serving the web UI.
Binds directly to `FilePersistentPriorityQueue` in `module.py`.
"""

import os
import sys
import json
import time
import urllib.parse
from http.server import HTTPServer, SimpleHTTPRequestHandler
from typing import Any, Dict, List

from module import FilePersistentPriorityQueue, PriorityQueueItem

PORT = int(os.environ.get("PORT", 8000))
DATA_DIR = os.environ.get("DATA_DIR", "./web_pq_storage")
QUEUE_NAME = "web_queue"

# Global Persistent Priority Queue instance
pq = FilePersistentPriorityQueue(
    storage_dir=DATA_DIR,
    queue_name=QUEUE_NAME,
    sync_mode=True,
    compaction_threshold=500,
)


def get_wal_tail(num_lines: int = 40) -> List[Dict[str, Any]]:
    """Reads the last N lines from the WAL file."""
    wal_path = os.path.join(DATA_DIR, f"{QUEUE_NAME}.wal")
    if not os.path.exists(wal_path):
        return []
    try:
        with open(wal_path, "r", encoding="utf-8") as f:
            lines = [line.strip() for line in f if line.strip()]
        recent_lines = lines[-num_lines:]
        parsed = []
        for l in recent_lines:
            if ":" in l:
                chk, payload = l.split(":", 1)
                try:
                    p_json = json.loads(payload)
                    parsed.append({
                        "checksum": chk,
                        "op": p_json.get("op"),
                        "data": p_json.get("data"),
                        "timestamp": p_json.get("t"),
                        "raw": l,
                    })
                except Exception:
                    parsed.append({"checksum": chk, "raw": l})
            else:
                parsed.append({"raw": l})
        return list(reversed(parsed))
    except Exception as e:
        return [{"error": str(e)}]


def get_snapshot_info() -> Dict[str, Any]:
    snapshot_path = os.path.join(DATA_DIR, f"{QUEUE_NAME}.snapshot.json")
    if os.path.exists(snapshot_path):
        try:
            stat = os.stat(snapshot_path)
            with open(snapshot_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            return {
                "exists": True,
                "size_bytes": stat.st_size,
                "item_count": len(data.get("items", [])),
                "timestamp": data.get("timestamp"),
            }
        except Exception:
            pass
    return {"exists": False, "size_bytes": 0, "item_count": 0, "timestamp": None}


def get_full_state() -> Dict[str, Any]:
    items = [item.to_dict() for item in pq._heap.all_items()]
    peek_min_item = pq.peek_min().to_dict() if pq.peek_min() else None
    peek_max_item = pq.peek_max().to_dict() if pq.peek_max() else None
    return {
        "items": items,
        "size": pq.size(),
        "is_empty": pq.is_empty(),
        "peek_min": peek_min_item,
        "peek_max": peek_max_item,
        "wal_tail": get_wal_tail(30),
        "snapshot_info": get_snapshot_info(),
    }


class PQRequestHandler(SimpleHTTPRequestHandler):
    """Custom request handler with REST API routing and static file delivery."""

    def __init__(self, *args, **kwargs):
        # Serve static assets from workspace directory
        super().__init__(*args, directory=os.path.abspath("."), **kwargs)

    def _send_json(self, status: int, data: Any):
        body = json.dumps(data).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/api/state":
            self._send_json(200, get_full_state())
        elif parsed.path == "/api/wal":
            self._send_json(200, {"wal": get_wal_tail(100)})
        elif parsed.path in ("/", "/index.html"):
            self.path = "/index.html"
            super().do_GET()
        else:
            super().do_GET()

    def do_POST(self):
        global pq
        parsed = urllib.parse.urlparse(self.path)
        content_length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(content_length).decode("utf-8") if content_length > 0 else "{}"
        try:
            payload = json.loads(body) if body else {}
        except json.JSONDecodeError:
            payload = {}

        try:
            if parsed.path == "/api/insert":
                item_id = str(payload.get("item_id", "")).strip()
                if not item_id:
                    self._send_json(400, {"error": "item_id is required."})
                    return
                priority = float(payload.get("priority", 0.0))
                value = payload.get("value")
                item = pq.insert(item_id=item_id, priority=priority, value=value)
                self._send_json(200, {"success": True, "item": item.to_dict(), "state": get_full_state()})

            elif parsed.path == "/api/extract-min":
                item = pq.extract_min()
                self._send_json(200, {
                    "success": True,
                    "extracted": item.to_dict() if item else None,
                    "state": get_full_state(),
                })

            elif parsed.path == "/api/extract-max":
                item = pq.extract_max()
                self._send_json(200, {
                    "success": True,
                    "extracted": item.to_dict() if item else None,
                    "state": get_full_state(),
                })

            elif parsed.path == "/api/peek-min":
                item = pq.peek_min()
                self._send_json(200, {"item": item.to_dict() if item else None})

            elif parsed.path == "/api/peek-max":
                item = pq.peek_max()
                self._send_json(200, {"item": item.to_dict() if item else None})

            elif parsed.path == "/api/update":
                item_id = str(payload.get("item_id", "")).strip()
                if not item_id:
                    self._send_json(400, {"error": "item_id is required."})
                    return
                new_priority = float(payload.get("priority", 0.0))
                new_value = payload.get("value")
                item = pq.update(item_id=item_id, new_priority=new_priority, new_value=new_value)
                if not item:
                    self._send_json(404, {"error": f"Item '{item_id}' not found."})
                    return
                self._send_json(200, {"success": True, "item": item.to_dict(), "state": get_full_state()})

            elif parsed.path == "/api/delete":
                item_id = str(payload.get("item_id", "")).strip()
                if not item_id:
                    self._send_json(400, {"error": "item_id is required."})
                    return
                item = pq.delete(item_id=item_id)
                if not item:
                    self._send_json(404, {"error": f"Item '{item_id}' not found."})
                    return
                self._send_json(200, {"success": True, "deleted": item.to_dict(), "state": get_full_state()})

            elif parsed.path == "/api/clear":
                pq.clear()
                self._send_json(200, {"success": True, "state": get_full_state()})

            elif parsed.path == "/api/compact":
                pq.compact()
                self._send_json(200, {"success": True, "state": get_full_state()})

            elif parsed.path == "/api/simulate-crash":
                # Close current instance abruptly without explicit clean compaction
                if pq._wal_file and not pq._wal_file.closed:
                    pq._wal_file.flush()
                    pq._wal_file.close()
                time.sleep(0.2)
                # Reopen from disk files
                pq = FilePersistentPriorityQueue(
                    storage_dir=DATA_DIR,
                    queue_name=QUEUE_NAME,
                    sync_mode=True,
                    compaction_threshold=500,
                )
                self._send_json(200, {
                    "success": True,
                    "message": "Crash simulated! Priority Queue successfully rehydrated from WAL and snapshot.",
                    "state": get_full_state(),
                })

            elif parsed.path == "/api/seed":
                scenario = payload.get("scenario", "workforce")
                pq.clear()

                if scenario == "workforce":
                    # SaralWeb workforce management preset
                    seeds = [
                        ("EMERGENCY_ICU_NURSE", 1.0, {"dept": "Healthcare", "role": "ICU Nurse Urgent Cover", "sla_mins": 15}),
                        ("OVERTIME_VIOLATION_ALARM", 2.5, {"dept": "Compliance", "worker": "Ramesh K.", "hours": 62, "max_allowed": 48}),
                        ("SECURITY_GUARD_NIGHT", 4.0, {"dept": "Facility", "site": "Sector 62 Hub", "urgency": "High"}),
                        ("DELIVERY_FLEET_DRIVER", 7.0, {"dept": "Logistics", "zone": "North Depot", "orders_pending": 45}),
                        ("PAYROLL_TAX_CALC_JOB", 10.0, {"dept": "Finance", "period": "Aug-2026", "records": 3400}),
                        ("WEEKLY_TIMESHEET_ARCHIVE", 20.0, {"dept": "HR", "status": "Routine Background Task"}),
                    ]
                elif scenario == "os_scheduler":
                    # OS process scheduling
                    seeds = [
                        ("KERNEL_INTERRUPT_TIMER", 0.1, {"pid": 0, "type": "Hardware Interrupt"}),
                        ("AUDIO_DSP_BUFFER", 1.2, {"pid": 812, "type": "Realtime Multimedia"}),
                        ("RENDER_ENGINE_FRAME", 3.5, {"pid": 2041, "type": "Interactive UI"}),
                        ("WEB_BROWSER_THREAD", 8.0, {"pid": 3892, "type": "User Foreground"}),
                        ("DISK_DEFRAG_BACKGROUND", 19.5, {"pid": 9101, "type": "Idle Background"}),
                    ]
                elif scenario == "network_qos":
                    # Network traffic QoS
                    seeds = [
                        ("VOIP_SIP_PACKET", 1.0, {"protocol": "UDP", "port": 5060, "priority": "Voice QoS"}),
                        ("STREAMING_VIDEO_CHUNK", 3.0, {"protocol": "HLS/RTP", "bitrate": "4K", "buffer_ms": 120}),
                        ("DATABASE_RPC_QUERY", 5.5, {"protocol": "gRPC", "deadline_ms": 50}),
                        ("HTTP_REST_REQUEST", 10.0, {"protocol": "HTTPS", "method": "GET /api/feed"}),
                        ("BULK_BACKUP_TRANSFER", 30.0, {"protocol": "SFTP", "size_gb": 12.4}),
                    ]
                else:
                    # Random 8 items
                    import random
                    seeds = [(f"TASK_{i+1:03d}", round(random.uniform(1.0, 50.0), 1), {"seed": i}) for i in range(8)]

                for item_id, prio, val in seeds:
                    pq.insert(item_id, prio, val)

                self._send_json(200, {"success": True, "state": get_full_state()})

            else:
                self._send_json(404, {"error": f"Endpoint '{parsed.path}' not found."})

        except ValueError as e:
            self._send_json(400, {"error": str(e)})
        except Exception as e:
            self._send_json(500, {"error": f"Server error: {str(e)}"})


def run_server():
    server_address = ("", PORT)
    httpd = HTTPServer(server_address, PQRequestHandler)
    print(f"=======================================================")
    print(f"  Persistent Priority Queue Web Server Live!")
    print(f"  URL: http://localhost:{PORT}")
    print(f"  Storage Directory: {os.path.abspath(DATA_DIR)}")
    print(f"=======================================================")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down server...")
    finally:
        pq.close()
        httpd.server_close()


if __name__ == "__main__":
    run_server()
