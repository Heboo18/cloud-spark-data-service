"""Persistence layer.

All state lives under DATA_ROOT (a Docker volume shared with every Spark worker)
as JSON documents and data files. When AZURE_STORAGE_CONNECTION_STRING is set,
every file written is mirrored to an Azure Blob Storage container and restored
from it on start-up, so uploads, results and job history survive VM rebuilds.
"""
import glob
import logging
import os
import shutil
import threading
import uuid
from datetime import datetime, timezone

from spark_jobs.common import DATA_ROOT, path, read_json, write_json

log = logging.getLogger("store")


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def new_id(prefix):
    return f"{prefix}{datetime.now(timezone.utc).strftime('%y%m%d%H%M%S')}{uuid.uuid4().hex[:4]}"


# ----------------------------------------------------------------------------
# Azure Blob mirror
# ----------------------------------------------------------------------------
class BlobMirror:
    def __init__(self):
        self.client = None
        conn = os.environ.get("AZURE_STORAGE_CONNECTION_STRING", "").strip()
        self.container_name = os.environ.get("AZURE_STORAGE_CONTAINER", "spark-service")
        if not conn:
            log.info("Azure Blob mirror disabled (no connection string)")
            return
        try:
            from azure.storage.blob import BlobServiceClient
            svc = BlobServiceClient.from_connection_string(conn)
            self.client = svc.get_container_client(self.container_name)
            if not self.client.exists():
                self.client.create_container()
            log.info("Azure Blob mirror enabled: container %s", self.container_name)
        except Exception as e:  # keep the app usable even if storage is misconfigured
            log.error("Azure Blob mirror failed to start: %s", e)
            self.client = None

    @property
    def enabled(self):
        return self.client is not None

    def _rel(self, p):
        return os.path.relpath(p, DATA_ROOT).replace(os.sep, "/")

    def upload(self, local_path):
        if not self.enabled or not os.path.exists(local_path):
            return
        try:
            if os.path.isdir(local_path):
                for f in glob.glob(os.path.join(local_path, "**", "*"), recursive=True):
                    if os.path.isfile(f):
                        self.upload(f)
                return
            with open(local_path, "rb") as fh:
                self.client.upload_blob(self._rel(local_path), fh, overwrite=True)
        except Exception as e:
            log.error("Blob upload failed for %s: %s", local_path, e)

    def upload_async(self, local_path):
        threading.Thread(target=self.upload, args=(local_path,), daemon=True).start()

    def delete_prefix(self, local_path):
        if not self.enabled:
            return
        try:
            prefix = self._rel(local_path)
            for b in self.client.list_blobs(name_starts_with=prefix):
                self.client.delete_blob(b.name)
        except Exception as e:
            log.error("Blob delete failed for %s: %s", local_path, e)

    def restore(self):
        """Download blobs that are missing locally (e.g. after recreating the VM)."""
        if not self.enabled:
            return 0
        n = 0
        try:
            for b in self.client.list_blobs():
                dest = os.path.join(DATA_ROOT, *b.name.split("/"))
                if os.path.exists(dest):
                    continue
                os.makedirs(os.path.dirname(dest), exist_ok=True)
                with open(dest, "wb") as fh:
                    fh.write(self.client.download_blob(b.name).readall())
                n += 1
        except Exception as e:
            log.error("Blob restore failed: %s", e)
        log.info("Restored %d files from Azure Blob", n)
        return n


blob = BlobMirror()


def dir_size(p):
    if os.path.isfile(p):
        return os.path.getsize(p)
    return sum(os.path.getsize(f) for f in glob.glob(os.path.join(p, "**", "*"), recursive=True)
               if os.path.isfile(f))


# ----------------------------------------------------------------------------
# Datasets
# ----------------------------------------------------------------------------
def list_datasets():
    out = [read_json(p) for p in glob.glob(path("datasets", "*", "meta.json"))]
    return sorted([d for d in out if d], key=lambda d: d.get("created", ""), reverse=True)


def get_dataset(ds_id):
    return read_json(path("datasets", ds_id, "meta.json"))


def save_dataset(meta, sync=True):
    p = path("datasets", meta["id"], "meta.json")
    write_json(p, meta)
    if sync:
        blob.upload_async(path("datasets", meta["id"]))
    return meta


def delete_dataset(ds_id):
    d = path("datasets", ds_id)
    shutil.rmtree(d, ignore_errors=True)
    blob.delete_prefix(d)


# ----------------------------------------------------------------------------
# Jobs
# ----------------------------------------------------------------------------
STATUSES = ["Scheduled", "Running", "Completed", "Failed"]


def save_job(job, sync=True):
    p = path("jobs", f"{job['id']}.json")
    write_json(p, job)
    if sync:
        blob.upload_async(p)
    return job


def get_job(job_id):
    return read_json(path("jobs", f"{job_id}.json"))


def list_jobs(dataset_id=None, bench_id=None):
    out = []
    for p in glob.glob(path("jobs", "*.json")):
        j = read_json(p)
        if not j:
            continue
        if dataset_id and j.get("dataset_id") != dataset_id:
            continue
        if bench_id and j.get("bench_id") != bench_id:
            continue
        out.append(j)
    return sorted(out, key=lambda j: j.get("created", ""), reverse=True)


def get_result(job_id):
    return read_json(path("results", job_id, "result.json"))


def update_job(job_id, **fields):
    j = get_job(job_id) or {"id": job_id}
    j.update(fields)
    return save_job(j)


# ----------------------------------------------------------------------------
# Benchmarks
# ----------------------------------------------------------------------------
def save_benchmark(b):
    p = path("benchmarks", f"{b['id']}.json")
    write_json(p, b)
    blob.upload_async(p)
    return b


def get_benchmark(bid):
    return read_json(path("benchmarks", f"{bid}.json"))


def list_benchmarks():
    out = [read_json(p) for p in glob.glob(path("benchmarks", "*.json"))]
    return sorted([b for b in out if b], key=lambda b: b.get("created", ""), reverse=True)


def benchmark_summary(b):
    """Average execution time per cluster size, speedup and efficiency."""
    jobs = [get_job(j) for j in b.get("job_ids", [])]
    jobs = [j for j in jobs if j]
    rows, base = [], None
    done = sum(1 for j in jobs if j.get("status") in ("Completed", "Failed"))
    for n in sorted(b["sizes"]):
        runs = [j for j in jobs if j.get("cluster_size") == n and j.get("status") == "Completed"
                and j.get("spark_seconds") is not None]
        times = [float(j["spark_seconds"]) for j in runs]
        walls = [float(j["duration"]) for j in runs if j.get("duration") is not None]
        avg = sum(times) / len(times) if times else None
        if n == min(b["sizes"]) and avg:
            base = avg * n if n != 1 else avg   # T1 (scaled if the smallest size is not 1)
        rows.append({"n": n, "runs": len(times), "times": [round(t, 2) for t in times],
                     "avg": avg, "min": min(times) if times else None, "max": max(times) if times else None,
                     "avg_wall": sum(walls) / len(walls) if walls else None})
    for r in rows:
        if base and r["avg"]:
            r["speedup"] = base / r["avg"]
            r["efficiency"] = r["speedup"] / r["n"]
        else:
            r["speedup"] = r["efficiency"] = None
    return {"rows": rows, "total": len(jobs), "done": done,
            "failed": sum(1 for j in jobs if j.get("status") == "Failed")}


def ensure_dirs():
    for d in ("datasets", "jobs", "results", "logs", "benchmarks", "tmp"):
        os.makedirs(path(d), exist_ok=True)
