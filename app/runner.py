"""Job runner: submits each job to the Databricks job "spark-data-service-runner"
(serverless Spark) through the Jobs API, follows its state and collects the results.

Jobs are executed one after another so that performance measurements are not
disturbed by other jobs. States shown to the user: Queued -> Running -> Completed / Failed.
"""
import logging
import os
import queue
import threading
import time

import store
from common import path, read_json

log = logging.getLogger("runner")

RUNNER_JOB_ID = os.environ.get("RUNNER_JOB_ID", "").strip()
JOB_TIMEOUT = int(os.environ.get("JOB_TIMEOUT_SECONDS", "5400"))
POLL_SECONDS = 4
LEVELS = [1, 2, 4, 8]

_q = queue.Queue()
_started = False
_lock = threading.Lock()
current = {"job_id": None}


def runner_job_id():
    return int(RUNNER_JOB_ID) if RUNNER_JOB_ID.isdigit() else None


def submit(job_type, dataset_id, params, cluster_size, **extra):
    ds = store.get_dataset(dataset_id)
    job = {
        "id": store.new_id("job"), "type": job_type, "dataset_id": dataset_id,
        "dataset_name": ds["name"] if ds else dataset_id,
        "params": params or {}, "cluster_size": int(cluster_size), "status": "Queued",
        "created": store.now_iso(), "started": None, "ended": None, "duration": None,
        "spark_seconds": None, "error": None, "run_id": None, "run_page_url": None,
    }
    if job_type == "prepare":
        job["new_dataset_id"] = store.new_id("ds")
    job.update(extra)
    store.save_job(job)
    _q.put(job["id"])
    return job


def _iso(ms):
    if not ms:
        return None
    from datetime import datetime, timezone
    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat(timespec="seconds")


def _state(run):
    lc = getattr(run.state.life_cycle_state, "value", str(run.state.life_cycle_state)) if run.state else None
    rs = getattr(run.state.result_state, "value", None) if run.state and run.state.result_state else None
    return lc, rs, (run.state.state_message if run.state else "")


def _write_log(job_id, w, run):
    lines = [f"Databricks run {run.run_id}  {run.run_page_url}\n"]
    try:
        task_run = run.tasks[0].run_id if run.tasks else run.run_id
        out = w.jobs.get_run_output(task_run)
        if out.logs:
            lines.append(out.logs)
        if out.error:
            lines.append("\nERROR: " + out.error)
        if out.error_trace:
            lines.append("\n" + out.error_trace)
    except Exception as e:
        lines.append(f"(could not read the run output: {e})")
    p = path("logs", f"{job_id}.log")
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "w") as f:
        f.write("\n".join(lines))
    store.volume.upload(p)


def _finish_prepare(job, result):
    nd = result.get("new_dataset")
    if not nd:
        return
    parent = store.get_dataset(job["dataset_id"]) or {}
    meta = {
        "id": job["new_dataset_id"], "name": f"{parent.get('name', 'dataset')} (prepared)",
        "format": nd["format"], "path": nd["path"], "columns": nd["columns"], "rows": nd.get("rows"),
        "size_bytes": nd.get("size_bytes") or parent.get("size_bytes"), "created": store.now_iso(),
        "source": "prepared", "parent_id": job["dataset_id"], "job_id": job["id"],
        "operations": job.get("params", {}),
    }
    store.save_dataset(meta)


def run_one(job_id):
    job = store.get_job(job_id)
    if not job or job.get("status") not in ("Queued", "Running"):
        return
    w = store.volume.w
    if w is None or runner_job_id() is None:
        store.update_job(job_id, status="Failed", ended=store.now_iso(),
                         error="The app is not connected to the Databricks runner job (RUNNER_JOB_ID).")
        return
    current["job_id"] = job_id
    run_id = job.get("run_id")
    if not run_id:  # submit a new run of the runner job
        resp = w.jobs.run_now(job_id=runner_job_id(),
                              job_parameters={"job_id": job_id, "root": store.VOLUME_ROOT})
        run_id = getattr(resp, "run_id", None) or resp.response.run_id
        store.update_job(job_id, run_id=run_id)

    t0, run = time.time(), None
    while True:
        run = w.jobs.get_run(run_id)
        lc, rs, msg = _state(run)
        fields = {"databricks_state": lc, "run_page_url": run.run_page_url}
        if lc in ("RUNNING", "TERMINATING") and store.get_job(job_id).get("status") != "Running":
            fields.update(status="Running", started=_iso(run.start_time) or store.now_iso())
        store.update_job(job_id, sync=False, **fields)
        if lc in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
            break
        if time.time() - t0 > JOB_TIMEOUT:
            w.jobs.cancel_run(run_id)
            msg = f"Cancelled after {JOB_TIMEOUT} s"
        time.sleep(POLL_SECONDS)

    store.volume.download_dir(f"results/{job_id}", force=True)
    result = read_json(path("results", job_id, "result.json"), {}) or {}
    ok = rs == "SUCCESS" and result.get("status") == "Completed"
    start_ms = run.start_time
    end_ms = run.end_time or int(time.time() * 1000)
    store.update_job(
        job_id, status="Completed" if ok else "Failed",
        started=store.get_job(job_id).get("started") or _iso(start_ms), ended=_iso(end_ms),
        duration=round((end_ms - start_ms) / 1000, 3) if start_ms else None,
        spark_seconds=result.get("spark_seconds"), summary=result.get("summary"),
        error=None if ok else (result.get("error") or msg or f"Databricks run ended: {lc} {rs}"),
        databricks_state=f"{lc} / {rs}")
    _write_log(job_id, w, run)
    if ok and job.get("type") == "prepare":
        _finish_prepare(store.get_job(job_id), result)
    current["job_id"] = None


def _loop():
    while True:
        job_id = _q.get()
        try:
            run_one(job_id)
        except Exception as e:
            log.exception("Job %s crashed", job_id)
            store.update_job(job_id, status="Failed", ended=store.now_iso(), error=f"Runner error: {e}")
        finally:
            current["job_id"] = None
            _q.task_done()


def start():
    """Start the worker thread; jobs left Queued/Running by a previous app instance are resumed."""
    global _started
    with _lock:
        if _started:
            return
        _started = True
    for j in sorted(store.list_jobs(), key=lambda j: j.get("created", "")):
        if j.get("status") in ("Queued", "Running", "Scheduled"):
            _q.put(j["id"])
    threading.Thread(target=_loop, daemon=True, name="job-runner").start()


def queue_length():
    return _q.qsize()


def platform_status():
    """Information shown on the Platform page."""
    w = store.volume.w
    info = {"ok": False, "volume": store.VOLUME_ROOT, "job_id": RUNNER_JOB_ID or None, "runs": []}
    if w is None:
        info["error"] = "Databricks SDK not configured"
        return info
    try:
        info["host"] = w.config.host
        if runner_job_id():
            jd = w.jobs.get(runner_job_id())
            info["job_name"] = jd.settings.name
            info["job_url"] = f"{w.config.host.rstrip('/')}/jobs/{runner_job_id()}"
            for r in w.jobs.list_runs(job_id=runner_job_id(), limit=10):
                lc, rs, _ = _state(r)
                info["runs"].append({"run_id": r.run_id, "state": f"{lc} {rs or ''}".strip(),
                                     "start": _iso(r.start_time), "url": r.run_page_url,
                                     "duration": round((r.run_duration or 0) / 1000, 1) or None})
        info["ok"] = True
    except Exception as e:
        info["error"] = str(e)
    return info
