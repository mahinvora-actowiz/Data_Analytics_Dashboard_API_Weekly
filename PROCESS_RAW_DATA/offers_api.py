import os
import re
import subprocess
import sys
import threading
import uuid
from datetime import datetime, timedelta, timezone

from dotenv import load_dotenv
from fastapi import APIRouter, HTTPException, Query
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse
from pymongo import MongoClient
from pymongo.errors import DuplicateKeyError

load_dotenv()

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
OFFERS_SCRIPT = os.getenv("OFFERS_SCRIPT", os.path.join(BASE_DIR, "import_flipkart_offers.py"))
OFFERS_TIMEOUT = int(os.getenv("OFFERS_TIMEOUT_SECONDS", "1800"))
JOBS_COLLECTION = os.getenv("OFFERS_JOBS_COLLECTION", "offers_jobs")

router = APIRouter()
_client = None
_indexed = False


def _col():
    global _client, _indexed
    if _client is None:
        _client = MongoClient(os.getenv("MONGO_URI"), serverSelectionTimeoutMS=15000)
    col = _client[os.getenv("DATABASE_NAME")][JOBS_COLLECTION]
    if not _indexed:
        col.create_index("job_id", unique=True)
        col.create_index("date_of_file")
        # at most ONE running job per date (atomic guard against double requests)
        col.create_index(
            [("date_of_file", 1)], unique=True, name="one_running_per_date",
            partialFilterExpression={"status": "running"},
        )
        _indexed = True
    return col


def _now():
    return datetime.now(timezone.utc)


def _reply(code, **body):
    return JSONResponse(status_code=code, content=jsonable_encoder(body))


def _run(job_id: str, date_iso: str):
    col = _col()
    status, message, results, errors, tail = "failed", "", {}, [], ""
    try:
        env = os.environ.copy()
        env["PYTHONIOENCODING"] = "utf-8"  # script prints emoji; avoid cp1252 crash on Windows pipes
        p = subprocess.run(
            [sys.executable, OFFERS_SCRIPT, date_iso],
            cwd=os.path.dirname(OFFERS_SCRIPT), env=env,
            capture_output=True, text=True, encoding="utf-8", errors="replace",
            timeout=OFFERS_TIMEOUT,
        )
        out = (p.stdout or "") + (p.stderr or "")
        tail = "\n".join(out.strip().splitlines()[-30:])
        m = re.search(r"Summary: (\d+) successful, (\d+) failed, (\d+) total offers", out)
        if m:
            results = {"offers_imported": int(m.group(3)),
                       "collection": f"flipkart_offers_{date_iso.replace('-', '')}"}
        if p.returncode == 0 and m and int(m.group(1)) == 1:
            status, message = "completed", "Offers import completed successfully!"
        else:
            last = tail.splitlines()[-1] if tail else "no output"
            message = f"Offers import failed (exit code {p.returncode}): {last}"
            errors = [{"at": _now().isoformat(), "error": message}]
    except subprocess.TimeoutExpired:
        message = f"Offers import timed out after {OFFERS_TIMEOUT}s"
        errors = [{"at": _now().isoformat(), "error": message}]
    except Exception as e:
        message = f"Offers import crashed: {e}"
        errors = [{"at": _now().isoformat(), "error": message}]
    col.update_one(
        {"job_id": job_id},
        {"$set": {"status": status, "message": message, "results": results, "errors": errors,
                  "output_tail": tail, "completed_at": _now().isoformat(), "updated_at": _now()}},
    )


@router.api_route("/process-offers", methods=["GET", "POST"])
def process_offers(date: str = Query(..., description="DD-MM-YYYY, e.g. 21-10-2026")):
    try:
        d = datetime.strptime(date, "%d-%m-%Y")
    except ValueError:
        raise HTTPException(400, "Invalid date. Use DD-MM-YYYY, e.g. 21-10-2026")
    date_iso = d.strftime("%Y-%m-%d")

    if not os.path.isfile(OFFERS_SCRIPT):
        raise HTTPException(500, f"Offers script not found: {OFFERS_SCRIPT}")

    col = _col()
    # a 'running' job that outlived the timeout means the API restarted mid-run -> close it out
    col.update_many(
        {"status": "running", "updated_at": {"$lt": _now() - timedelta(seconds=OFFERS_TIMEOUT + 60)}},
        {"$set": {"status": "failed", "message": "Marked failed: no result (API restarted?)",
                  "completed_at": _now().isoformat(), "updated_at": _now()}},
    )

    running = col.find_one({"date_of_file": date_iso, "status": "running"}, {"_id": 0})
    if running:
        return _reply(409, status="already_running",
                      message=f"Offers for {date} are already being processed. Not starting again.", job=running)

    done = col.find_one({"date_of_file": date_iso, "status": "completed"}, {"_id": 0}, sort=[("created_at", -1)])
    if done:
        return _reply(409, status="already_processed",
                      message=f"Offers for {date} were already imported successfully on {done.get('completed_at')}. Not running again.",
                      job=done)

    job_id = str(uuid.uuid4())
    now = _now()
    try:
        col.insert_one({
            "job_id": job_id, "date_of_file": date_iso, "status": "running",
            "message": "Offers import started",
            "iteration_count": col.count_documents({"date_of_file": date_iso}) + 1,
            "results": {}, "errors": [], "output_tail": "",
            "created_at": now, "started_at": now.isoformat(), "completed_at": None, "updated_at": now,
        })
    except DuplicateKeyError:
        return _reply(409, status="already_running",
                      message=f"Offers for {date} were just started by another request. Not starting again.")

    threading.Thread(target=_run, args=(job_id, date_iso), daemon=True).start()
    return {"status": "started", "job_id": job_id, "date_of_file": date_iso}


@router.get("/process-offers/jobs")
def offers_jobs(limit: int = 20):
    return list(_col().find({}, {"_id": 0}).sort("created_at", -1).limit(limit))


@router.get("/process-offers/jobs/{job_id}")
def offers_job(job_id: str):
    doc = _col().find_one({"job_id": job_id}, {"_id": 0})
    if not doc:
        raise HTTPException(404, "Job not found")
    return doc


@router.get("/process-offers/status")
def offers_status():
    doc = _col().find_one({"status": "running"}, {"_id": 0}) \
        or _col().find_one({}, {"_id": 0}, sort=[("created_at", -1)])
    return doc or {"status": "idle"}