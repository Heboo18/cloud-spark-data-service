# Cloud-Based Parallel Data Processing Service

A web service that lets users upload datasets, inspect and prepare them, and run distributed
analytics and machine-learning jobs on an **Apache Spark standalone cluster (PySpark)** deployed on
**Microsoft Azure**. Uploaded data, results and job history are stored persistently in
**Azure Blob Storage**, so they remain available after the session ends.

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
| Dataset upload, inspection & preparation | Upload CSV / JSON / Parquet (TXT, PDF, XLSX, ZIP converted automatically). Spark computes rows, columns, types, missing / zero values, distinct counts, min / max / mean / std, duplicates and correlations. Preparation: drop or impute missing values (mean / median / mode), remove duplicates, min-max or z-score scaling, column removal. The result is saved as a new Parquet dataset. |
| Spark cluster | Spark 3.5 standalone: 1 master + 8 one-core workers (Docker). Each job chooses its cluster size (1, 2, 4 or 8 workers) through `spark.cores.max`. |
| 4 analytics tasks | **Classification** (Random Forest / Logistic Regression), **Clustering** (K-Means with silhouette and elbow analysis), **FP-Growth** association rules, **Time-based aggregation** (day / week / month / year with growth and moving average). |
| Job monitoring & history | Every job goes through Scheduled → Running → Completed / Failed, with submit, start and end times, duration, Spark processing time, errors and a filtered log. |
| Performance evaluation | One click re-runs a job on 1, 2, 4 and 8 workers, 3 times each. The page shows average time, speedup (T1/Tn), efficiency (speedup/n), charts and a CSV export. |
| Persistent cloud storage | All files are mirrored to Azure Blob Storage and restored automatically on start-up. |

## Architecture

```
Browser ──HTTP──► web container (Flask + gunicorn, Spark driver)
                     │  job queue → spark-submit (client mode)
                     ▼
              spark-master:7077 ──► spark-worker ×8 (1 core each)
                     │                     │
                     └──── shared volume /data (datasets, results, job documents)
                                   │
                                   └──► Azure Blob Storage (persistent copy)
```

```
app/
  app.py              Flask routes (pages and JSON API)
  runner.py           job queue, builds the spark-submit command per cluster size
  store.py            JSON document store for datasets/jobs/benchmarks + Azure Blob mirror
  uploads.py          upload handling, format conversion, schema detection
  spark_jobs/
    run_job.py        entry point executed by spark-submit
    tasks.py          PySpark code: inspection, preparation and the 4 analytics tasks
  templates/, static/ user interface (Bootstrap 5, Chart.js)
scripts/
  setup_vm.sh         installs Docker on Ubuntu
  fetch_datasets.py   downloads the two UCI datasets and registers them
Dockerfile, docker-compose.yml
```

## Run

```bash
cp .env.example .env          # add the Azure Storage connection string
docker compose up -d --build  # starts master, 8 workers and the web app on port 80
docker compose exec web python /scripts/fetch_datasets.py   # optional: load the sample datasets
```

Step-by-step deployment on Azure (in Arabic): [DEPLOY_AR.md](DEPLOY_AR.md).

## Datasets

* **Covertype** — UCI Machine Learning Repository, 581,012 rows, 54 features, 7 classes (classification, clustering).
* **Online Retail II** — UCI Machine Learning Repository, about 1.07 million invoice lines from 2009–2011 (FP-Growth, time aggregation).

## Links

* Live service: `http://<your-vm-dns-name>`
* Demo video: `<YouTube link>`
