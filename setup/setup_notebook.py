# Databricks notebook source
# MAGIC %md
# MAGIC # Setup — Cloud-Based Parallel Data Processing Service
# MAGIC Run this notebook **once** (Run all). It creates:
# MAGIC 1. the Unity Catalog volume `workspace.default.spark_service` (cloud storage for datasets, results and job history),
# MAGIC 2. the Databricks job `spark-data-service-runner`, which executes `jobs/run_job.py` with PySpark on serverless compute.
# MAGIC
# MAGIC After creating the Databricks App, run the last cell again to give the app access (optional if you added the app resources).

# COMMAND ----------

import os
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import compute, jobs

CATALOG, SCHEMA, VOLUME = "workspace", "default", "spark_service"
VOLUME_ROOT = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
JOB_NAME = "spark-data-service-runner"
APP_NAME = "spark-data-service"

w = WorkspaceClient()

# Folder of this repository in the workspace (…/cloud-spark-data-service)
try:
    nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    REPO = "/Workspace" + nb_path.rsplit("/setup/", 1)[0]
except Exception:
    me = w.current_user.me().user_name
    REPO = f"/Workspace/Users/{me}/cloud-spark-data-service"
RUN_JOB = f"{REPO}/jobs/run_job.py"
print("Repository folder:", REPO)
print("Spark job script :", RUN_JOB)

# COMMAND ----------

# 1) Cloud storage: Unity Catalog volume
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME} COMMENT 'Datasets, results and job history of the Spark data service'")
for d in ("datasets", "jobs", "results", "logs", "benchmarks", "incoming"):
    os.makedirs(f"{VOLUME_ROOT}/{d}", exist_ok=True)
print("Volume ready:", VOLUME_ROOT, os.listdir(VOLUME_ROOT))

# COMMAND ----------

# 2) The Spark runner job (serverless, one run at a time, extra runs wait in the queue)
def environment():
    # Environment version 4 or newer is needed for Spark ML (pyspark.ml) on serverless compute
    try:
        return compute.Environment(environment_version="4")
    except TypeError:
        return compute.Environment(client="4")

settings = dict(
    name=JOB_NAME,
    tasks=[jobs.Task(
        task_key="run_spark_task",
        spark_python_task=jobs.SparkPythonTask(
            python_file=RUN_JOB, source=jobs.Source.WORKSPACE,
            parameters=["{{job.parameters.job_id}}", "{{job.parameters.root}}"]),
        environment_key="spark_env")],
    environments=[jobs.JobEnvironment(environment_key="spark_env", spec=environment())],
    parameters=[jobs.JobParameterDefinition(name="job_id", default=""),
                jobs.JobParameterDefinition(name="root", default=VOLUME_ROOT)],
    max_concurrent_runs=1,
    queue=jobs.QueueSettings(enabled=True),
)
existing = list(w.jobs.list(name=JOB_NAME))
if existing:
    job_id = existing[0].job_id
    w.jobs.reset(job_id=job_id, new_settings=jobs.JobSettings(**settings))
    print("Updated job", JOB_NAME, job_id)
else:
    job_id = w.jobs.create(**settings).job_id
    print("Created job", JOB_NAME, job_id)
print(f"Open it: {w.config.host}/jobs/{job_id}")

# COMMAND ----------

# 3) (After the app exists) give the app's service principal access to the volume and the job
try:
    sp = w.apps.get(APP_NAME).service_principal_client_id
    for stmt in [f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `{sp}`",
                 f"GRANT USE SCHEMA ON SCHEMA {CATALOG}.{SCHEMA} TO `{sp}`",
                 f"GRANT READ VOLUME, WRITE VOLUME ON VOLUME {CATALOG}.{SCHEMA}.{VOLUME} TO `{sp}`"]:
        spark.sql(stmt)
    w.jobs.update_permissions(job_id=str(job_id), access_control_list=[
        jobs.JobAccessControlRequest(service_principal_name=sp,
                                     permission_level=jobs.JobPermissionLevel.CAN_MANAGE_RUN)])
    print("Permissions granted to the app", APP_NAME, sp)
except Exception as e:
    print("App not found yet or permissions already set through app resources:", e)
