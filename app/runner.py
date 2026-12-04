"""Job queue: runs one Spark job at a time through spark-submit.

Running jobs one after another keeps the measurements fair (a job never
competes with another for the workers) and gives the clear life-cycle
Scheduled -> Running -> Completed / Failed shown in the UI.
"""
import logging
import os
import queue
import subprocess
import threading
import time

import store
from spark_jobs.common import path, read_json

log = logging.getLogger("runner")

SPARK_HOME = os.environ.get("SPARK_HOME", "/opt/spark")
SPARK_SUBMIT = os.environ.get("SPARK_SUBMIT", os.path.join(SPARK_HOME, "bin", "spark-submit"))
SPARK_MASTER = os.environ.get("SPARK_MASTER", "spark://spark-master:7077")
DRIVER_HOST = os.environ.get("SPARK_DRIVER_HOST", "web")
EXECUTOR_MEMORY = os.environ.get("SPARK_EXECUTOR_MEMORY", "1g")
DRIVER_MEMORY = os.environ.get("SPARK_DRIVER_MEMORY", "2g")
PARTITIONS = int(os.environ.get("SPARK_PARTITIONS", "16"))
JOB_TIMEOUT = int(os.environ.get("JOB_TIMEOUT_SECONDS", "7200"))
MAX_WORKERS = int(os.environ.get("SPARK_MAX_WORKERS", "8"))
RUN_JOB = os.path.join(os.path.dirname(os.path.abspath(__file__)), "spark_jobs", "run_job.py")

_q = queue.Queue()
_started = False
_lock = threading.Lock()
current = {"job_id": None}


def build_command(job):
    n = int(job.get("cluster_size", 1))
    if SPARK_MASTER.startswith("local"):
        master = f"local[{n}]"
        extra = []
    else:
        master = SPARK_MASTER
        extra = [
            "--conf", f"spark.cores.max={n}",
            "--conf", "spark.executor.cores=1",
            "--conf", f"spark.executor.memory={EXECUTOR_MEMORY}",
            "--conf", f"spark.driver.host={DRIVER_HOST}",
            "--conf", "spark.driver.bindAddress=0.0.0.0",
            # wait until all requested executors are up before starting the work
            "--conf", "spark.scheduler.minRegisteredResourcesRatio=1.0",
            "--conf", "spark.scheduler.maxRegisteredResourcesWaitingTime=120s",
        ]
    return [SPARK_SUBMIT, "--master", master, "--driver-memory", DRIVER_MEMORY,
            "--conf", f"spark.sql.shuffle.partitions={PARTITIONS}",
            "--conf", f"spark.default.parallelism={PARTITIONS}",
            "--conf", "spark.dynamicAllocation.enabled=false",
            "--conf", "spark.ui.showConsoleProgress=false",
            *extra, RUN_JOB, job["id"]]


def submit(job_type, dataset_id, params, cluster_size, **extra):
    job = {
        "id": store.new_id("job"), "type": job_type, "dataset_id": dataset_id,
        "params": params or {}, "cluster_size": int(cluster_size), "status": "Scheduled",
        "created": store.now_iso(), "started": None, "ended": None, "duration": None,
        "spark_seconds": None, "error": None, "partitions": PARTITIONS,
    }
    ds = store.get_dataset(dataset_id)
    job["dataset_name"] = ds["name"] if ds else dataset_id
    if job_type == "prepare":
        job["new_dataset_id"] = store.new_id("ds")
    job.update(extra)
    store.save_job(job)
    _q.put(job["id"])
    return job


def _finish_prepare(job, result):
    nd = result.get("new_dataset")
    if not nd:
        return
    parent = store.get_dataset(job["dataset_id"]) or {}
    meta = {
        "id": job["new_dataset_id"], "name": f"{parent.get('name', 'dataset')} (prepared)",
        "format": nd["format"], "path": nd["path"], "columns": nd["columns"], "rows": nd.get("rows"),
        "size_bytes": store.dir_size(path(nd["path"])), "created": store.now_iso(),
        "source": "prepared", "parent_id": job["dataset_id"], "job_id": job["id"],
        "operations": job.get("params", {}),
    }
    store.save_dataset(meta)


def run_one(job_id):
    job = store.get_job(job_id)
    if not job or job.get("status") != "Scheduled":
        return
    current["job_id"] = job_id
    t0 = time.time()
    store.update_job(job_id, status="Running", started=store.now_iso())
    log_path = path("logs", f"{job_id}.log")
    cmd = build_command(job)
    rc = None
    try:
        with open(log_path, "w") as lf:
            lf.write("$ " + " ".join(cmd) + "\n\n")
            lf.flush()
            proc = subprocess.Popen(cmd, stdout=lf, stderr=subprocess.STDOUT)
            try:
                rc = proc.wait(timeout=JOB_TIMEOUT)
            except subprocess.TimeoutExpired:
                proc.kill()
                rc = -9
    except Exception as e:
        log.exception("spark-submit failed to start")
        with open(log_path, "a") as lf:
            lf.write(f"\nFailed to start spark-submit: {e}\n")

    result = read_json(path("results", job_id, "result.json"), {}) or {}
    job = store.get_job(job_id)
    status = "Completed" if rc == 0 and result.get("status") == "Completed" else "Failed"
    error = None
    if status == "Failed":
        error = result.get("error") or (f"Timed out after {JOB_TIMEOUT}s" if rc == -9 else None) \
            or _last_error_line(log_path) or f"spark-submit exited with code {rc}"
    store.update_job(job_id, status=status, ended=store.now_iso(),
                     duration=round(time.time() - t0, 3),
                     spark_seconds=result.get("spark_seconds"),
                     summary=result.get("summary"), error=error,
                     executors=result.get("executors"))
    if status == "Completed" and job.get("type") == "prepare":
        _finish_prepare(job, result)
    store.blob.upload_async(path("results", job_id))
    store.blob.upload_async(log_path)
    current["job_id"] = None


def _last_error_line(log_path):
    try:
        with open(log_path) as f:
            lines = [l.strip() for l in f if "Error" in l or "Exception" in l]
        return lines[-1][:500] if lines else None
    except OSError:
        return None


def _loop():
    while True:
        job_id = _q.get()
        try:
            run_one(job_id)
        except Exception:
            log.exception("Job %s crashed", job_id)
            store.update_job(job_id, status="Failed", ended=store.now_iso(), error="Internal error in job runner")
        finally:
            _q.task_done()


def start():
    """Start the worker thread and re-queue jobs left over from a previous run."""
    global _started
    with _lock:
        if _started:
            return
        _started = True
    for j in sorted(store.list_jobs(), key=lambda j: j.get("created", "")):
        if j.get("status") == "Running":
            store.update_job(j["id"], status="Failed", ended=store.now_iso(),
                             error="Interrupted: the service restarted while the job was running")
        elif j.get("status") == "Scheduled":
            _q.put(j["id"])
    threading.Thread(target=_loop, daemon=True, name="job-runner").start()


def queue_length():
    return _q.qsize()
