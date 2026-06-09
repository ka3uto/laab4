import json
import math
import os
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from cache import MemoryCache
from flask import Flask, jsonify, render_template, send_file
from flask_socketio import SocketIO, emit

try:
    from celery import Celery
    from celery.result import AsyncResult
except ImportError:
    Celery = None
    AsyncResult = None

ROWS = 60
COLS = 100
STATS_KEY = "grid_stats"
EXPORT_DIR = Path("exports")
META_FILE = Path("exports_metadata.json")
EXPORT_DIR.mkdir(exist_ok=True)
grid = [[0 for _ in range(COLS)] for _ in range(ROWS)]
cache = MemoryCache()
local_tasks = {}

app = Flask(__name__)
app.config.update(
    SECRET_KEY="collaborative-grid-lab4",
    CELERY_BROKER_URL="redis://localhost:6379/0",
    CELERY_RESULT_BACKEND="redis://localhost:6379/0",
)
socketio = SocketIO(app, cors_allowed_origins="*", async_mode="threading")

# Default mode works without Redis. Set USE_CELERY=1 only when Redis and worker are available.
USE_CELERY = os.getenv("USE_CELERY", "0") == "1" and Celery is not None
celery = None
if Celery is not None:
    celery = Celery(app.import_name, broker=app.config["CELERY_BROKER_URL"], backend=app.config["CELERY_RESULT_BACKEND"])
    celery.conf.update(task_track_started=True, broker_connection_retry_on_startup=True)


def active_cells():
    return [{"row": r, "col": c} for r in range(ROWS) for c in range(COLS) if grid[r][c]]


def active_cells_from_snapshot(snapshot):
    return [{"row": r, "col": c} for r in range(ROWS) for c in range(COLS) if snapshot[r][c]]


def calculate_stats(snapshot=None):
    source = snapshot if snapshot is not None else grid
    total = ROWS * COLS
    active = sum(sum(row) for row in source)
    inactive = total - active
    entropy = 0.0
    for value in (active, inactive):
        if value:
            probability = value / total
            entropy -= probability * math.log2(probability)
    return {
        "total": total,
        "active": active,
        "inactive": inactive,
        "fill_percent": round(active / total * 100, 2),
        "entropy": round(entropy, 4),
    }


def get_stats():
    return cache.get_or_set(STATS_KEY, calculate_stats)


def refresh_stats():
    return cache.set(STATS_KEY, calculate_stats())


def load_metadata():
    if not META_FILE.exists():
        return []
    return json.loads(META_FILE.read_text(encoding="utf-8"))


def save_metadata(items):
    META_FILE.write_text(json.dumps(items, ensure_ascii=False, indent=2), encoding="utf-8")


def create_export_file(snapshot, stats, task_id):
    export_id = str(uuid.uuid4())
    file_path = EXPORT_DIR / f"grid-export-{export_id}.json"
    payload = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "rows": ROWS,
        "cols": COLS,
        "active": active_cells_from_snapshot(snapshot),
        "stats": stats,
    }
    file_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    metadata = load_metadata()
    metadata.append({"export_id": export_id, "task_id": task_id, "file": str(file_path), "created_at": payload["created_at"]})
    save_metadata(metadata)
    return {"export_id": export_id, "download_url": f"/api/exports/{export_id}/download"}


def run_local_export(task_id, snapshot, stats):
    local_tasks[task_id] = {"state": "STARTED", "meta": {"step": "Формування JSON-експорту"}}
    try:
        time.sleep(2)
        local_tasks[task_id] = {"state": "SUCCESS", "result": create_export_file(snapshot, stats, task_id)}
    except Exception as exc:
        local_tasks[task_id] = {"state": "FAILURE", "error": str(exc)}


def export_grid_task(self, snapshot, stats):
    self.update_state(state="STARTED", meta={"step": "Формування JSON-експорту"})
    time.sleep(2)
    return create_export_file(snapshot, stats, self.request.id)


def cleanup_old_exports():
    metadata = [item for item in load_metadata() if Path(item["file"]).exists()]
    save_metadata(metadata)
    return {"kept": len(metadata)}


if celery is not None:
    export_grid_task = celery.task(bind=True)(export_grid_task)
    cleanup_old_exports = celery.task(cleanup_old_exports)
    celery.conf.beat_schedule = {"cleanup-exports-every-minute": {"task": "app.cleanup_old_exports", "schedule": 60.0}}
cache.set(STATS_KEY, calculate_stats())


@app.get("/")
def index():
    return render_template("index.html")


@app.post("/api/exports")
def create_export():
    snapshot = [row[:] for row in grid]
    stats = get_stats()
    if USE_CELERY:
        task = export_grid_task.delay(snapshot, stats)
        return jsonify({"task_id": task.id, "status_url": f"/api/tasks/{task.id}", "mode": "celery"}), 202

    task_id = str(uuid.uuid4())
    local_tasks[task_id] = {"state": "PENDING"}
    threading.Thread(target=run_local_export, args=(task_id, snapshot, stats), daemon=True).start()
    return jsonify({"task_id": task_id, "status_url": f"/api/tasks/{task_id}", "mode": "local"}), 202


@app.get("/api/tasks/<task_id>")
def task_status(task_id):
    if not USE_CELERY:
        task = local_tasks.get(task_id, {"state": "PENDING"})
        response = {"task_id": task_id, "state": task["state"]}
        if task["state"] == "SUCCESS":
            response["result"] = task["result"]
        elif task["state"] == "FAILURE":
            response["error"] = task["error"]
        elif "meta" in task:
            response["meta"] = task["meta"]
        return jsonify(response)

    result = AsyncResult(task_id, app=celery)
    response = {"task_id": task_id, "state": result.state}
    if result.state == "SUCCESS":
        response["result"] = result.result
    elif result.state in {"FAILURE", "RETRY"}:
        response["error"] = str(result.info)
    elif isinstance(result.info, dict):
        response["meta"] = result.info
    return jsonify(response)


@app.get("/api/exports/<export_id>/download")
def download_export(export_id):
    for item in load_metadata():
        if item["export_id"] == export_id:
            return send_file(item["file"], as_attachment=True, download_name=f"grid-export-{export_id}.json")
    return jsonify({"error": "Експорт не знайдено"}), 404


@socketio.on("connect")
def handle_connect():
    emit("state_init", {"rows": ROWS, "cols": COLS, "active": active_cells(), "stats": get_stats()})


@socketio.on("toggle_cell")
def handle_toggle_cell(payload):
    row = payload.get("row") if isinstance(payload, dict) else None
    col = payload.get("col") if isinstance(payload, dict) else None
    if not isinstance(row, int) or not isinstance(col, int) or row < 0 or row >= ROWS or col < 0 or col >= COLS:
        emit("server_error", {"message": "Некоректні координати клітинки."})
        return
    grid[row][col] = 0 if grid[row][col] else 1
    stats = refresh_stats()
    emit("cell_updated", {"row": row, "col": col, "state": grid[row][col]}, broadcast=True)
    emit("stats_updated", stats, broadcast=True)


if __name__ == "__main__":
    print("Lab4 працює без Redis. Для режиму Celery/Redis запусти з USE_CELERY=1.")
    socketio.run(app, host="127.0.0.1", port=5000, debug=True, allow_unsafe_werkzeug=True)
