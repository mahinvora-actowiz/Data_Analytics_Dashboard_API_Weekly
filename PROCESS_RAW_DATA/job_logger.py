"""Shared job logger: writes pipeline job status to MongoDB.

Used by the scripts (no-op unless JOB_ID env var is set) and by pipeline_api.py.
CLI (called by the bat):  python job_logger.py finish <exit_code>
"""
import os
import sys
import time
from datetime import datetime, timedelta, timezone

from dotenv import load_dotenv
from pymongo import MongoClient
from pymongo.errors import DuplicateKeyError

load_dotenv()

MONGO_URI = os.getenv("MONGO_URI")
DATABASE_NAME = os.getenv("DATABASE_NAME")
JOBS_COLLECTION = os.getenv("JOBS_COLLECTION", "pipeline_jobs_weekly")
LOCK_COLLECTION = os.getenv("LOCK_COLLECTION", "pipeline_locks_weekly")
LOCK_ID = "ksdb_pipeline"
LOCK_STALE_SECONDS = 600

_client = None


def _db():
    global _client
    if _client is None:
        _client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=15000, retryWrites=True)
    return _client[DATABASE_NAME]


def _now():
    return datetime.now(timezone.utc)


def _jobs():
    return _db()[JOBS_COLLECTION]


def _lock():
    return _db()[LOCK_COLLECTION]


# ------------------------------------------------------------------
# API-side functions
# ------------------------------------------------------------------
def acquire_lock(job_id: str) -> bool:
    """Atomic: succeeds only if no lock exists, it is released, or its heartbeat is stale."""
    cutoff = _now() - timedelta(seconds=LOCK_STALE_SECONDS)
    try:
        _lock().update_one(
            {"_id": LOCK_ID, "$or": [{"job_id": None}, {"heartbeat": {"$lt": cutoff}}]},
            {"$set": {"job_id": job_id, "heartbeat": _now()}},
            upsert=True,
        )
        return True
    except DuplicateKeyError:
        return False


def release_lock(job_id: str):
    _lock().update_one({"_id": LOCK_ID, "job_id": job_id}, {"$set": {"job_id": None}})


def create_job(job_id: str, date_of_file: str) -> dict:
    now = _now()
    _jobs().create_index("job_id", unique=True)
    _jobs().create_index("date_of_file")
    # Anything still "running" at this point lost its lock (stale) -> close it out
    _jobs().update_many(
        {"status": "running"},
        {"$set": {"status": "failed", "completed_at": now.isoformat(), "updated_at": now,
                  "message": "Marked failed: superseded by a newer run (stale heartbeat)"}},
    )
    doc = {
        "job_id": job_id,
        "date_of_file": date_of_file,
        "status": "running",
        "stage": "starting",
        "message": "Pipeline started",
        "qa_status": "pending",
        "iteration_count": _jobs().count_documents({"date_of_file": date_of_file}) + 1,
        "results": {},
        "errors": [],
        "pid": None,
        "created_at": now,
        "started_at": now.isoformat(),
        "completed_at": None,
        "updated_at": now,
    }
    _jobs().insert_one(doc)
    return doc


def update(job_id: str, **fields):
    fields["updated_at"] = _now()
    _jobs().update_one({"job_id": job_id}, {"$set": fields})


def heartbeat(job_id: str, **fields):
    now = _now()
    fields["updated_at"] = now
    _jobs().update_one({"job_id": job_id}, {"$set": fields})
    _lock().update_one({"_id": LOCK_ID, "job_id": job_id}, {"$set": {"heartbeat": now}})


def get_status(job_id: str):
    d = _jobs().find_one({"job_id": job_id}, {"status": 1})
    return d["status"] if d else None


def get_job(job_id: str):
    return _jobs().find_one({"job_id": job_id}, {"_id": 0})


def list_jobs(limit: int = 20):
    return list(_jobs().find({}, {"_id": 0}).sort("created_at", -1).limit(limit))


def running_jobs():
    return list(_jobs().find({"status": "running"}, {"_id": 0}))


def fail(job_id: str, message: str):
    now = _now()
    _jobs().update_one(
        {"job_id": job_id, "status": "running"},
        {"$set": {"status": "failed", "message": message, "completed_at": now.isoformat(), "updated_at": now},
         "$push": {"errors": {"at": now.isoformat(), "error": message}}},
    )


# exit code from the bat -> (status, qa_status, message)
_RC = {
    0: ("completed", "done", "Pipeline completed successfully!"),
    1: ("failed", "skipped", "Copy & insert failed - pipeline aborted"),
    2: ("failed", "skipped", "ETL import failed (APIs were restarted)"),
    3: ("completed", "failed", "Pipeline completed, but the monitor reported errors"),
}


def finish(job_id: str, rc: int):
    status, qa, msg = _RC.get(rc, ("failed", "skipped", f"Pipeline exited with code {rc}"))
    now = _now()
    _jobs().update_one(
        {"job_id": job_id, "status": "running"},
        {"$set": {"status": status, "qa_status": qa, "message": msg, "stage": "finished",
                  "completed_at": now.isoformat(), "updated_at": now}},
    )
    release_lock(job_id)


# ------------------------------------------------------------------
# Script-side helpers: no-op without JOB_ID, never break the pipeline
# ------------------------------------------------------------------
def _safe(fn):
    def wrapper(*args, **kwargs):
        job_id = os.getenv("JOB_ID")
        if not job_id:
            return None
        try:
            return fn(job_id, *args, **kwargs)
        except Exception as e:
            print(f"[job_logger] {fn.__name__} skipped: {e}")
            return None
    return wrapper


@_safe
def set_stage(job_id, stage):
    heartbeat(job_id, stage=stage)


@_safe
def set_results(job_id, results: dict):
    fields = {f"results.{k}": v for k, v in results.items()}
    fields["updated_at"] = _now()
    _jobs().update_one({"job_id": job_id}, {"$set": fields})

def completed_job(date_of_file: str):
    return _jobs().find_one(
        {"date_of_file": date_of_file, "status": "completed"},
        {"_id": 0},
        sort=[("created_at", -1)],
    )

@_safe
def add_error(job_id, message):
    now = _now()
    _jobs().update_one(
        {"job_id": job_id},
        {"$push": {"errors": {"at": now.isoformat(), "error": str(message)[:2000]}},
         "$set": {"updated_at": now}},
    )


if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "finish":
        jid = os.getenv("JOB_ID")
        if jid:
            for attempt in range(3):
                try:
                    finish(jid, int(sys.argv[2]))
                    break
                except Exception as e:
                    print(f"[job_logger] finish attempt {attempt + 1} failed: {e}")
                    time.sleep(5)