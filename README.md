# Cloud-Based Parallel Data Processing Service

A web service that lets users upload datasets, inspect and prepare them, and run distributed
analytics and machine-learning jobs with **Apache Spark (PySpark)** on **Databricks serverless
compute**. Datasets, results and the job history are stored in a **Unity Catalog volume**
(cloud storage), so they remain available after the session ends.

## Team

| Name | Student ID |
|---|---|
| Student1 name | 000000000 |
| Student2 name | 000000000 |
| Student3 name | 000000000 |

Faculty of Information Technology, The Islamic University of Gaza
Course: Cloud and Distributed Systems (SICT 4313) — Instructor: Dr. Rebhi S. Baraka

## Features

| Requirement | Implementation |
|---|---|
| Dataset upload and validation | Upload CSV / JSON / Parquet; TXT, PDF, XLSX, ZIP, GZ and headerless `.data` files are converted to CSV. Large files can be placed in the volume folder `incoming/` and imported. |
| Cloud storage and job execution | Every dataset is stored in `/Volumes/workspace/default/spark_service`. Each operation is submitted through the Databricks Jobs API to the job `spark-data-service-runner`, which reads the dataset from the volume with Spark and writes the outputs back to it. |
| Job monitoring and history | Queued → Running → Completed / Failed, with submit, start and end times, duration, Spark processing time, error messages, the Databricks run link and the run log. |
| Data preparation | Spark computes rows, columns, data types, missing values and percentages, zero counts, distinct counts, min / max / mean / std, duplicates and correlations (saved as CSV). Operations: drop or impute missing values (mean / median / mode), remove duplicates, min-max or z-score scaling, remove columns. The result is saved as a new Parquet dataset. |
| 4 analytics tasks (Spark MLlib) | **Classification** (Random Forest / Logistic Regression), **Clustering** (K-Means with silhouette and elbow analysis), **FP-Growth** association rules, **Time-based aggregation** (day / week / month / year, growth and moving average). |
| Performance evaluation | One click re-runs a job with 1, 2, 4 and 8 parallel workers, 3 times each; the app computes average time, speedup (T1/Tn) and efficiency (speedup/n), draws charts and exports CSV. |

### Parallel workers on Databricks Free Edition

Databricks Free Edition provides serverless compute only, so the number of machines cannot be
chosen. As the closest available configuration, a run with *n* workers splits the data into *n*
partitions and sets `spark.sql.shuffle.partitions = n`; at most *n* Spark tasks run at the same
time, which emulates a cluster with *n* single-core workers.

## Architecture

```
Browser ──HTTPS──► Databricks App (Flask)
                     │  upload / download ── Files API ──► Unity Catalog volume
                     │  submit + monitor ─── Jobs API ───► job "spark-data-service-runner"
                     ▼                                        │ serverless PySpark
              job history, results  ◄──── volume ◄────────────┘ reads data, writes results
```

```
app/                 Databricks App (Flask UI, job runner, volume storage)
  app.py, runner.py, store.py, uploads.py, common.py, app.yaml, requirements.txt
  templates/, static/
jobs/                Spark code executed by the Databricks job
  run_job.py         entry point (job id, volume root)
  tasks.py           inspection, preparation and the 4 analytics tasks
setup/
  setup_notebook.py  creates the volume and the runner job (run once)
```

## Deployment

Step-by-step guide (Arabic): [DATABRICKS_AR.md](DATABRICKS_AR.md).

1. Workspace → Create → Git folder → this repository.
2. Open `setup/setup_notebook` and run all cells.
3. Compute → Apps → Create app (custom) named `spark-data-service`, with resources:
   job `spark-data-service-runner` (Can manage run, key `runner-job`) and volume
   `workspace.default.spark_service` (Can read and write, key `volume`).
4. Deploy the app from the folder `app/` of the Git folder.

## Datasets

* **Covertype** — UCI Machine Learning Repository, 581,012 rows, 54 features, 7 classes (classification, clustering).
* **Online Retail II** — UCI Machine Learning Repository, about 1.07 million invoice lines, 2009–2011 (FP-Growth, time aggregation).

## Links

* Application: `<Databricks App URL>`
* Demo video: `<YouTube link>`
