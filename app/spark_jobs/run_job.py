"""Entry point executed through spark-submit for every job.

Usage: spark-submit ... run_job.py <job_id>
Reads /data/jobs/<job_id>.json, runs the task on the Spark cluster and writes
/data/results/<job_id>/result.json (+ CSV files). Exit code != 0 means failure.
"""
import os
import sys
import time
import traceback

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession  # noqa: E402

from common import DATA_ROOT, path, read_json, write_json  # noqa: E402
from tasks import TASKS, load_dataset  # noqa: E402


class Ctx:
    def __init__(self, job, dataset, out_dir):
        self.job = job
        self.dataset = dataset
        self.out_dir = out_dir
        self.data_root = DATA_ROOT
        self.files = []
        self.new_dataset_id = job.get("new_dataset_id")
        self.new_dataset = None


def main(job_id):
    job = read_json(path("jobs", f"{job_id}.json"))
    if not job:
        raise SystemExit(f"Job {job_id} not found")
    dataset = read_json(path("datasets", job["dataset_id"], "meta.json"))
    if not dataset:
        raise SystemExit(f"Dataset {job['dataset_id']} not found")
    out_dir = path("results", job_id)
    os.makedirs(out_dir, exist_ok=True)

    spark = (SparkSession.builder
             .appName(f"{job['type']}-{job_id}-n{job.get('cluster_size', 1)}")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext
    params = job.get("params", {})
    result = {"job_id": job_id, "status": "Failed"}
    t0 = time.perf_counter()
    try:
        df = load_dataset(spark, dataset, DATA_ROOT,
                          replicate=params.get("replicate", 1),
                          partitions=params.get("partitions") or job.get("partitions"))
        ctx = Ctx(job, dataset, out_dir)
        res = TASKS[job["type"]](spark, df, params, ctx)
        spark_seconds = time.perf_counter() - t0
        res["files"] = ctx.files
        res.update({
            "job_id": job_id, "status": "Completed",
            "spark_seconds": round(spark_seconds, 3),
            "executors": max(len(sc._jsc.sc().statusTracker().getExecutorInfos()) - 1, 0),
            "default_parallelism": sc.defaultParallelism,
            "spark_version": spark.version,
            "app_id": sc.applicationId,
        })
        if ctx.new_dataset:
            res["new_dataset"] = ctx.new_dataset
        result = res
    except Exception as e:  # report the error to the UI in plain words
        result.update({"error": f"{type(e).__name__}: {e}",
                       "traceback": traceback.format_exc()[-4000:],
                       "spark_seconds": round(time.perf_counter() - t0, 3)})
    finally:
        write_json(os.path.join(out_dir, "result.json"), result)
        spark.stop()
    if result.get("status") != "Completed":
        sys.exit(1)


if __name__ == "__main__":
    main(sys.argv[1])
