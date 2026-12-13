"""Persistence layer of the web application.

The permanent copy of every dataset, job document, result and benchmark lives in a
Unity Catalog volume (cloud storage), e.g. /Volumes/workspace/default/spark_service.
The app keeps a local working copy under DATA_ROOT and synchronises it with the volume
through the Databricks Files API. Spark jobs read and write the volume directly.
"""
import glob
import io
import logging
import os
import shutil
import uuid
from datetime import datetime, timezone

from common import DATA_ROOT, path, read_json, write_json

log = logging.getLogger("store")
VOLUME_ROOT = os.environ.get("VOLUME_ROOT", "/Volumes/workspace/default/spark_service").rstrip("/")


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def new_id(prefix):
    return f"{prefix}{datetime.now(timezone.utc).strftime('%y%m%d%H%M%S')}{uuid.uuid4().hex[:4]}"


# ----------------------------------------------------------------------------
# Unity Catalog volume (cloud storage)
# ----------------------------------------------------------------------------
class VolumeStorage:
    def __init__(self):
        self.w = None
        if os.environ.get("LOCAL_ONLY"):
            log.info("LOCAL_ONLY set: volume synchronisation disabled")
            return
        try:
            from databricks.sdk import WorkspaceClient
            self.w = WorkspaceClient()
            log.info("Using Unity Catalog volume %s", VOLUME_ROOT)
        except Exception as e:
            log.error("Databricks SDK not available: %s", e)

    @property
    def enabled(self):
        return self.w is not None

    @staticmethod
    def rel(local_path):
        return os.path.relpath(local_path, DATA_ROOT).replace(os.sep, "/")

    @staticmethod
    def remote(rel):
        return f"{VOLUME_ROOT}/{rel}".rstrip("/")

    def upload(self, local_path):
        """Copy a local file or folder to the volume (overwriting)."""
        if not self.enabled or not os.path.exists(local_path):
            return
        if os.path.isdir(local_path):
            for f in glob.glob(os.path.join(local_path, "**", "*"), recursive=True):
                if os.path.isfile(f):
                    self.upload(f)
            return
        with open(local_path, "rb") as fh:
            self.w.files.upload(self.remote(self.rel(local_path)), fh, overwrite=True)

    def list_files(self, rel):
        """All files below a folder of the volume (relative paths)."""
        if not self.enabled:
            return []
        out, stack = [], [self.remote(rel)]
        while stack:
            d = stack.pop()
            try:
                entries = list(self.w.files.list_directory_contents(d))
            except Exception:
                continue
            for e in entries:
                if e.is_directory:
                    stack.append(e.path.rstrip("/"))
                else:
                    out.append(e.path[len(VOLUME_ROOT) + 1:])
        return out

    def download_file(self, rel, force=False):
        dest = path(*rel.split("/"))
        if not self.enabled or (os.path.exists(dest) and not force):
            return dest
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        resp = self.w.files.download(self.remote(rel))
        with open(dest, "wb") as fh:
            shutil.copyfileobj(resp.contents, fh)
        return dest

    def download_dir(self, rel, force=False):
        for f in self.list_files(rel):
            self.download_file(f, force=force)

    def delete(self, rel):
        if not self.enabled:
            return
        files = self.list_files(rel)
        for f in files:
            try:
                self.w.files.delete(self.remote(f))
            except Exception as e:
                log.warning("delete %s: %s", f, e)
        dirs = sorted({"/".join(f.split("/")[:i]) for f in files for i in range(1, f.count("/") + 1)},
                      key=len, reverse=True)
        for d in dirs:
            if d.startswith(rel.rstrip("/")):
                try:
                    self.w.files.delete_directory(self.remote(d))
                except Exception:
                    pass
        try:
            self.w.files.delete(self.remote(rel))
        except Exception:
            pass

    def restore(self):
        """Bring job history, results and dataset descriptions back after an app restart."""
        if not self.enabled:
            return
        n = 0
        for folder in ("jobs", "results", "benchmarks", "logs"):
            for f in self.list_files(folder):
                if not os.path.exists(path(*f.split("/"))):
                    self.download_file(f)
                    n += 1
        for f in self.list_files("datasets"):
            if f.endswith("/meta.json"):
                self.download_file(f, force=True)
                n += 1
        log.info("Restored %d files from %s", n, VOLUME_ROOT)

    def incoming(self):
        """Files placed by the user in the volume folder 'incoming/' (for large uploads)."""
        return [f for f in self.list_files("incoming")]


volume = VolumeStorage()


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


def save_dataset(meta, upload_data=False):
    p = path("datasets", meta["id"], "meta.json")
    write_json(p, meta)
    volume.upload(path("datasets", meta["id"]) if upload_data else p)
    return meta


def ensure_dataset_local(meta):
    """Download the data of a dataset from the volume (used for the download button)."""
    folder = os.path.dirname(meta["path"]) if meta["format"] != "parquet" else meta["path"]
    volume.download_dir(folder)
    return path(meta["path"])


def delete_dataset(ds_id):
    shutil.rmtree(path("datasets", ds_id), ignore_errors=True)
    volume.delete(f"datasets/{ds_id}")


# ----------------------------------------------------------------------------
# Jobs
# ----------------------------------------------------------------------------
STATUSES = ["Queued", "Running", "Completed", "Failed"]


def save_job(job, sync=True):
    p = path("jobs", f"{job['id']}.json")
    write_json(p, job)
    if sync:
        volume.upload(p)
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


def update_job(job_id, sync=True, **fields):
    j = get_job(job_id) or {"id": job_id}
    j.update(fields)
    return save_job(j, sync=sync)


# ----------------------------------------------------------------------------
# Benchmarks
# ----------------------------------------------------------------------------
def save_benchmark(b):
    p = path("benchmarks", f"{b['id']}.json")
    write_json(p, b)
    volume.upload(p)
    return b


def get_benchmark(bid):
    return read_json(path("benchmarks", f"{bid}.json"))


def list_benchmarks():
    out = [read_json(p) for p in glob.glob(path("benchmarks", "*.json"))]
    return sorted([b for b in out if b], key=lambda b: b.get("created", ""), reverse=True)


def benchmark_summary(b):
    """Average execution time per parallelism level, speedup (T1/Tn) and efficiency (speedup/n)."""
    jobs = [j for j in (get_job(x) for x in b.get("job_ids", [])) if j]
    rows, base = [], None
    for n in sorted(b["sizes"]):
        runs = [j for j in jobs if j.get("cluster_size") == n and j.get("status") == "Completed"
                and j.get("spark_seconds") is not None]
        times = [float(j["spark_seconds"]) for j in runs]
        walls = [float(j["duration"]) for j in runs if j.get("duration") is not None]
        avg = sum(times) / len(times) if times else None
        if n == 1 and avg:
            base = avg
        rows.append({"n": n, "runs": len(times), "times": [round(t, 2) for t in times], "avg": avg,
                     "min": min(times) if times else None, "max": max(times) if times else None,
                     "avg_wall": sum(walls) / len(walls) if walls else None})
    for r in rows:
        r["speedup"] = base / r["avg"] if base and r["avg"] else None
        r["efficiency"] = r["speedup"] / r["n"] if r["speedup"] else None
    return {"rows": rows, "total": len(jobs),
            "done": sum(1 for j in jobs if j.get("status") in ("Completed", "Failed")),
            "failed": sum(1 for j in jobs if j.get("status") == "Failed")}


def ensure_dirs():
    for d in ("datasets", "jobs", "results", "logs", "benchmarks", "tmp"):
        os.makedirs(path(d), exist_ok=True)


def read_bytes(p):
    with open(p, "rb") as f:
        return io.BytesIO(f.read())
