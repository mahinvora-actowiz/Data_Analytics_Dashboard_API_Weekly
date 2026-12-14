import os
import subprocess
import sys
import threading
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

import psutil
from fastapi import FastAPI, HTTPException, Query
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse
from offers_api import router as offers_router

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE_DIR)  # job_logger.py sits next to this file; adjust if you move it
import job_logger as jl  # noqa: E402  (also loads .env)

BAT_FILE = os.getenv("PIPELINE_BAT", os.path.join(BASE_DIR, "main_pipeline.bat"))  # <-- your bat path
HEARTBEAT_SECONDS = 30


def _reply(code: int, **body):
    """JSON-safe response (job documents contain datetimes)."""
    return JSONResponse(status_code=code, content=jsonable_encoder(body))


def _active_job():
    """A 'running' job whose heartbeat is fresh. Stale ones are ignored."""
    cutoff = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(seconds=jl.LOCK_STALE_SECONDS)
    for j in jl.running_jobs():
        updated = j.get("updated_at")
        if updated is None or updated >= cutoff:
            return j
    return None


def _watch(job_id: str, pid: int, proc=None):
    """Heartbeat while the bat runs. If it dies without reporting, mark the job failed."""
    while True:
        time.sleep(HEARTBEAT_SECONDS)
        try:
            if jl.get_status(job_id) != "running":
                return  # bat reported its own result
            jl.heartbeat(job_id)
            alive = (proc.poll() is None) if proc else psutil.pid_exists(pid)
            if not alive:
                break
        except Exception as e:
            print(f"[watch] {e}")  # Mongo hiccup: keep trying
    code = proc.returncode if proc else None
    jl.fail(job_id, f"Pipeline process exited unexpectedly (exit code {code}) before reporting a result")
    jl.release_lock(job_id)


def _recover():
    """On API start: re-attach to bats that are still running, close out dead ones."""
    for job in jl.running_jobs():
        pid = job.get("pid")
        if pid and psutil.pid_exists(pid):
            threading.Thread(target=_watch, args=(job["job_id"], pid), daemon=True).start()
        else:
            jl.fail(job["job_id"], "Interrupted: pipeline process not found when API started")
            jl.release_lock(job["job_id"])


@asynccontextmanager
async def lifespan(app: FastAPI):
    _recover()
    yield


app = FastAPI(title="KSDB Pipeline Trigger", lifespan=lifespan)

app.include_router(offers_router)

@app.api_route("/process-ksdb", methods=["GET", "POST"])
def process_ksdb(date: str = Query(..., description="DD-MM-YYYY, e.g. 21-10-2026")):
    try:
        d = datetime.strptime(date, "%d-%m-%Y")
    except ValueError:
        raise HTTPException(400, "Invalid date. Use DD-MM-YYYY, e.g. 21-10-2026")
    date_of_file = d.strftime("%Y-%m-%d")

    if not os.path.isfile(BAT_FILE):
        raise HTTPException(500, f"Bat file not found: {BAT_FILE}")

    # 1) Something is running right now?
    active = _active_job()
    if active:
        if active.get("date_of_file") == date_of_file:
            msg = f"Date {date} is already being processed (stage: {active.get('stage')}). Not starting again."
        else:
            running_date = datetime.strptime(active["date_of_file"], "%Y-%m-%d").strftime("%d-%m-%Y")
            msg = f"Another run is in progress (date {running_date}). Try again after it finishes."
        return _reply(409, status="already_running", message=msg, job=active)

    # 2) This date already processed successfully?
    done = jl.completed_job(date_of_file)
    if done:
        return _reply(
            409,
            status="already_processed",
            message=f"Date {date} was already processed successfully on {done.get('completed_at')}. Not running again.",
            job=done,
        )

    # 3) Atomic lock (guards against two requests arriving at the same moment)
    job_id = str(uuid.uuid4())
    if not jl.acquire_lock(job_id):
        return _reply(409, status="already_running",
                      message="Another run just started. Not starting again.", job=_active_job())

    try:
        jl.create_job(job_id, date_of_file)
        env = os.environ.copy()
        env["PROCESS_DATE"] = date
        env["JOB_ID"] = job_id
        proc = subprocess.Popen(
            ["cmd.exe", "/c", BAT_FILE],
            cwd=os.path.dirname(BAT_FILE),
            env=env,
            creationflags=subprocess.CREATE_NEW_CONSOLE,  # visible terminal
        )
        jl.update(job_id, pid=proc.pid, stage="bat started")
    except Exception as e:
        jl.fail(job_id, f"Failed to start pipeline: {e}")
        jl.release_lock(job_id)
        raise HTTPException(500, f"Failed to start pipeline: {e}")

    threading.Thread(target=_watch, args=(job_id, proc.pid, proc), daemon=True).start()
    return {"status": "started", "job_id": job_id, "date_of_file": date_of_file}


@app.get("/process-ksdb/jobs")
def jobs(limit: int = 20):
    return jl.list_jobs(limit)


@app.get("/process-ksdb/jobs/{job_id}")
def job(job_id: str):
    doc = jl.get_job(job_id)
    if not doc:
        raise HTTPException(404, "Job not found")
    return doc


@app.get("/process-ksdb/status")
def status():
    running = jl.running_jobs()
    if running:
        return running[0]
    latest = jl.list_jobs(1)
    return latest[0] if latest else {"status": "idle"}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
                    "pipeline_api:app", 
                    host="0.0.0.0", 
                    port=9003, 
                    workers=2
                )