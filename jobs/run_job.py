"""Spark job executed by the Databricks job "spark-data-service-runner" on serverless compute.

Parameters (passed by the web app through the Jobs API):
    argv[1]  job id               e.g. job2612131900aa11
    argv[2]  storage root         e.g. /Volumes/workspace/default/spark_service

Reads <root>/jobs/<job id>.json, runs the requested task with PySpark and writes
<root>/results/<job id>/result.json together with the CSV outputs.
The level of parallelism (1, 2, 4 or 8) is applied by splitting the data into that many
partitions and using the same number of shuffle partitions, so at most that many Spark
tasks run at the same time.
"""
import os
import sys
import time
import traceback

for _d in {os.path.dirname(os.path.abspath(sys.argv[0] or ".")), os.getcwd(),
           os.path.dirname(os.path.abspath(globals().get("__file__", sys.argv[0] or ".")))}:
    if _d not in sys.path:
        sys.path.insert(0, _d)


def main(job_id, root):
    os.environ["DATA_ROOT"] = root
    from pyspark.sql import SparkSession

    import common
    common.DATA_ROOT = root
    from common import path, read_json, write_json
    from tasks import TASKS, load_dataset

    job = read_json(path("jobs", f"{job_id}.json"))
    if not job:
        raise SystemExit(f"Job description {job_id} not found under {root}/jobs")
    dataset = read_json(path("datasets", job["dataset_id"], "meta.json"))
    if not dataset:
        raise SystemExit(f"Dataset {job['dataset_id']} not found")
    out_dir = path("results", job_id)
    os.makedirs(out_dir, exist_ok=True)

    spark = SparkSession.builder.getOrCreate()
    n = int(job.get("cluster_size", 1))
    spark.conf.set("spark.sql.shuffle.partitions", str(n))

    params = job.get("params", {})
    result = {"job_id": job_id, "status": "Failed"}
    t0 = time.perf_counter()
    try:
        df = load_dataset(spark, dataset, root, replicate=params.get("replicate", 1), partitions=n)
        ctx = Ctx(job, dataset, out_dir, root)
        res = TASKS[job["type"]](spark, df, params, ctx)
        res["files"] = ctx.files
        res.update({"job_id": job_id, "status": "Completed",
                    "spark_seconds": round(time.perf_counter() - t0, 3),
                    "parallelism": n, "spark_version": spark.version})
        if ctx.new_dataset:
            res["new_dataset"] = ctx.new_dataset
        result = res
    except Exception as e:
        result.update({"error": f"{type(e).__name__}: {e}"[:2000],
                       "traceback": traceback.format_exc()[-4000:],
                       "spark_seconds": round(time.perf_counter() - t0, 3)})
    write_json(os.path.join(out_dir, "result.json"), result)
    print(f"{job_id}: {result['status']} in {result.get('spark_seconds')} s")
    if result["status"] != "Completed":
        raise RuntimeError(result.get("error"))


class Ctx:
    def __init__(self, job, dataset, out_dir, root):
        self.job = job
        self.dataset = dataset
        self.out_dir = out_dir
        self.data_root = root
        self.files = []
        self.new_dataset_id = job.get("new_dataset_id")
        self.new_dataset = None


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else "/Volumes/workspace/default/spark_service")
