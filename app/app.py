"""Cloud-Based Parallel Data Processing Service - web application (Flask, runs as a Databricks App)."""
import io
import json
import logging
import os
import threading
import zipfile

from flask import (Flask, abort, flash, jsonify, redirect, render_template, request,
                   send_file, send_from_directory, url_for)
from werkzeug.utils import secure_filename

import runner
import store
import uploads
from common import path

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")

app = Flask(__name__)
app.secret_key = os.environ.get("FLASK_SECRET", "change-me")
app.config["MAX_CONTENT_LENGTH"] = int(os.environ.get("MAX_UPLOAD_MB", "1024")) * 1024 * 1024

CLUSTER_SIZES = [1, 2, 4, 8]

TASK_INFO = {
    "inspect": ("Dataset inspection", "Size, rows, columns, types, missing/zero values, min/max, correlations"),
    "prepare": ("Data preparation", "Missing values, duplicates, scaling, column removal"),
    "classification": ("Classification (supervised)", "Random Forest or Logistic Regression"),
    "clustering": ("Clustering (unsupervised)", "K-Means with silhouette evaluation"),
    "fpgrowth": ("Association rules", "FP-Growth frequent itemsets and rules"),
    "time_aggregation": ("Time-based aggregation", "Totals and trends per day/week/month/year"),
}
ANALYTICS = ["classification", "clustering", "fpgrowth", "time_aggregation"]
PROCESSING = {}   # uploads being converted/stored in the background: key -> status dict


def register_in_background(local_path, name, display_name, source):
    """Conversion and upload to the volume can take minutes for big files (e.g. 1M-row Excel)."""
    key = store.new_id("up")
    PROCESSING[key] = {"name": display_name or name, "status": "processing", "started": store.now_iso()}

    def work():
        try:
            ds = uploads.register_file(local_path, name, display_name, source=source)
            PROCESSING[key].update(status="done", dataset_id=ds["id"])
        except Exception as e:
            logging.exception("upload processing failed")
            PROCESSING[key].update(status="failed", error=str(e))
            if os.path.exists(local_path):
                os.remove(local_path)
    threading.Thread(target=work, daemon=True).start()
    return key

store.ensure_dirs()
store.volume.restore()
runner.start()


@app.template_filter("num")
def fmt_num(v, nd=2):
    if v is None or v == "":
        return "—"
    if isinstance(v, bool):
        return str(v)
    if isinstance(v, int):
        return f"{v:,}"
    if isinstance(v, float):
        return f"{v:,.{nd}f}"
    return v


@app.template_filter("mb")
def fmt_mb(v):
    return f"{(v or 0) / 1e6:,.2f} MB"


@app.template_filter("dt")
def fmt_dt(v):
    return (v or "—").replace("T", " ").replace("+00:00", " UTC")


@app.context_processor
def inject():
    return {"TASK_INFO": TASK_INFO, "volume_enabled": store.volume.enabled, "VOLUME_ROOT": store.VOLUME_ROOT}


# ----------------------------------------------------------------------------
# Pages
# ----------------------------------------------------------------------------
@app.route("/")
def index():
    jobs = store.list_jobs()
    counts = {s: sum(1 for j in jobs if j.get("status") == s) for s in store.STATUSES}
    return render_template("index.html", datasets=store.list_datasets(), jobs=jobs[:8],
                           counts=counts, queue=runner.queue_length(),
                           runner_ok=bool(runner.runner_job_id() and store.volume.enabled))


@app.route("/cluster")
def cluster():
    return render_template("cluster.html", p=runner.platform_status(), levels=runner.LEVELS)


@app.route("/datasets", methods=["GET", "POST"])
def datasets():
    if request.method == "POST":
        f = request.files.get("file")
        if not f or not f.filename:
            flash("Choose a file to upload.", "warning")
            return redirect(url_for("datasets"))
        name = secure_filename(f.filename) or "upload"
        tmp = path("tmp", store.new_id("up") + "_" + name)
        f.save(tmp)
        if uploads.ext_of(name) not in uploads.ALLOWED:
            os.remove(tmp)
            flash(f"Unsupported file type '{name}'. Use CSV, JSON, Parquet, TXT, PDF, XLSX, ZIP or GZ.", "danger")
            return redirect(url_for("datasets"))
        register_in_background(tmp, name, request.form.get("name") or None, "upload")
        flash(f"'{name}' received. It is being converted and stored in the cloud volume — "
              "it appears in the list below when ready (large files can take a few minutes).", "success")
        return redirect(url_for("datasets"))
    try:
        incoming = store.volume.incoming()
    except Exception:
        incoming = []
    recent = sorted(PROCESSING.values(), key=lambda p: p["started"], reverse=True)[:5]
    return render_template("datasets.html", datasets=store.list_datasets(), incoming=incoming,
                           processing=recent, busy=any(p["status"] == "processing" for p in recent))


@app.route("/datasets/import", methods=["POST"])
def dataset_import():
    """Register a (large) file that was uploaded directly into the volume folder 'incoming/'."""
    rel = request.form.get("rel", "")
    if not rel.startswith("incoming/"):
        abort(400)
    try:
        local = store.volume.download_file(rel, force=True)
    except Exception as e:
        flash(f"Import failed: {e}", "danger")
        return redirect(url_for("datasets"))
    register_in_background(local, os.path.basename(rel), request.form.get("name") or None, "volume upload")
    flash(f"Importing '{rel}' — it appears in the list when ready.", "success")
    return redirect(url_for("datasets"))


@app.route("/datasets/<ds_id>")
def dataset(ds_id):
    ds = store.get_dataset(ds_id) or abort(404)
    jobs = store.list_jobs(dataset_id=ds_id)
    inspections = [j for j in jobs if j["type"] == "inspect" and j["status"] == "Completed"]
    insp = store.get_result(inspections[0]["id"]) if inspections else None
    parent = store.get_dataset(ds["parent_id"]) if ds.get("parent_id") else None
    return render_template("dataset.html", ds=ds, jobs=jobs, insp=insp,
                           insp_job=inspections[0] if inspections else None,
                           parent=parent, sizes=CLUSTER_SIZES)


@app.route("/datasets/<ds_id>/delete", methods=["POST"])
def dataset_delete(ds_id):
    ds = store.get_dataset(ds_id) or abort(404)
    store.delete_dataset(ds_id)
    flash(f"Dataset '{ds['name']}' deleted.", "info")
    return redirect(url_for("datasets"))


@app.route("/datasets/<ds_id>/download")
def dataset_download(ds_id):
    ds = store.get_dataset(ds_id) or abort(404)
    p = store.ensure_dataset_local(ds)
    base = secure_filename(ds["name"]) or ds_id
    if os.path.isfile(p):
        return send_file(p, as_attachment=True, download_name=f"{base}.{p.rsplit('.', 1)[-1]}")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        for root, _, files in os.walk(p):
            for fn in files:
                if fn.endswith(".parquet"):
                    z.write(os.path.join(root, fn), arcname=fn)
    buf.seek(0)
    return send_file(buf, as_attachment=True, download_name=f"{base}_parquet.zip", mimetype="application/zip")


@app.route("/analyze", methods=["GET", "POST"])
def analyze():
    if request.method == "POST":
        f = request.form
        task, ds_id = f.get("task"), f.get("dataset_id")
        if task not in TASK_INFO or not store.get_dataset(ds_id):
            flash("Choose a dataset and a task.", "warning")
            return redirect(url_for("analyze"))
        params = collect_params(task, f)
        job = runner.submit(task, ds_id, params, int(f.get("cluster_size", 1)))
        flash(f"Job submitted: {TASK_INFO[task][0]} on {job['cluster_size']} worker(s).", "success")
        return redirect(url_for("job", job_id=job["id"]))
    dss = store.list_datasets()
    return render_template("analyze.html", datasets=dss, sizes=CLUSTER_SIZES, analytics=ANALYTICS,
                           columns={d["id"]: d.get("columns", []) for d in dss},
                           selected_ds=request.args.get("dataset"), selected_task=request.args.get("task"))


def collect_params(task, f):
    lst = lambda k: [v for v in f.getlist(k) if v]  # noqa: E731
    p = {}
    if f.get("replicate") and f.get("replicate") != "1":
        p["replicate"] = int(f.get("replicate"))
    if task == "prepare":
        p.update(drop_columns=lst("drop_columns"), missing=f.get("missing", "none"),
                 dedup=bool(f.get("dedup")), scale=f.get("scale", "none"),
                 scale_exclude=lst("scale_exclude"))
    elif task == "classification":
        p.update(label_col=f.get("label_col"), feature_cols=lst("feature_cols"),
                 algorithm=f.get("algorithm", "random_forest"), test_ratio=float(f.get("test_ratio") or 0.2),
                 num_trees=int(f.get("num_trees") or 30), max_depth=int(f.get("max_depth") or 10))
    elif task == "clustering":
        p.update(feature_cols=lst("km_feature_cols"), k=int(f.get("k") or 4),
                 evaluate_k=bool(f.get("evaluate_k")))
    elif task == "fpgrowth":
        p.update(transaction_col=f.get("transaction_col"), item_col=f.get("item_col"),
                 items_col=f.get("items_col") or None, separator=f.get("separator") or ",",
                 min_support=float(f.get("min_support") or 0.02),
                 min_confidence=float(f.get("min_confidence") or 0.3))
    elif task == "time_aggregation":
        p.update(date_col=f.get("date_col"), value_col=f.get("value_col") or None,
                 value_col2=f.get("value_col2") or None,
                 value_expr="product" if f.get("value_col2") else None,
                 group_col=f.get("group_col") or None, granularity=f.get("granularity", "month"),
                 date_format=f.get("date_format") or None)
    return p


@app.route("/datasets/<ds_id>/inspect", methods=["POST"])
def dataset_inspect(ds_id):
    store.get_dataset(ds_id) or abort(404)
    job = runner.submit("inspect", ds_id, {}, int(request.form.get("cluster_size", 2)))
    flash("Inspection job submitted.", "success")
    return redirect(url_for("job", job_id=job["id"]))


@app.route("/datasets/<ds_id>/prepare", methods=["POST"])
def dataset_prepare(ds_id):
    store.get_dataset(ds_id) or abort(404)
    params = collect_params("prepare", request.form)
    if not (params["drop_columns"] or params["missing"] != "none" or params["dedup"] or params["scale"] != "none"):
        flash("Choose at least one preparation operation.", "warning")
        return redirect(url_for("dataset", ds_id=ds_id))
    job = runner.submit("prepare", ds_id, params, int(request.form.get("cluster_size", 2)))
    flash("Preparation job submitted. The prepared data will appear as a new dataset.", "success")
    return redirect(url_for("job", job_id=job["id"]))


@app.route("/jobs")
def jobs():
    status = request.args.get("status")
    js = store.list_jobs()
    if status:
        js = [j for j in js if j.get("status") == status]
    return render_template("jobs.html", jobs=js, status=status, statuses=store.STATUSES,
                           running=runner.current["job_id"])


@app.route("/jobs/<job_id>")
def job(job_id):
    j = store.get_job(job_id) or abort(404)
    res = store.get_result(job_id) if j["status"] in ("Completed", "Failed") else None
    log_tail = ""
    lp = path("logs", f"{job_id}.log")
    if os.path.exists(lp):
        with open(lp, errors="replace") as f:
            lines = [l for l in f if " INFO " not in l]
        log_tail = "".join(lines[-60:])
    bench = store.get_benchmark(j["bench_id"]) if j.get("bench_id") else None
    return render_template("job.html", j=j, res=res, log_tail=log_tail, sizes=CLUSTER_SIZES, bench=bench)


@app.route("/jobs/<job_id>/rerun", methods=["POST"])
def job_rerun(job_id):
    j = store.get_job(job_id) or abort(404)
    n = int(request.form.get("cluster_size", j.get("cluster_size", 1)))
    nj = runner.submit(j["type"], j["dataset_id"], j.get("params", {}), n)
    return redirect(url_for("job", job_id=nj["id"]))


@app.route("/jobs/<job_id>/files/<path:name>")
def job_file(job_id, name):
    return send_from_directory(path("results", job_id), name, as_attachment=True)


@app.route("/jobs/<job_id>/log")
def job_log(job_id):
    return send_from_directory(path("logs"), f"{job_id}.log", mimetype="text/plain")


@app.route("/api/jobs/<job_id>")
def api_job(job_id):
    return jsonify(store.get_job(job_id) or {})


@app.route("/api/jobs")
def api_jobs():
    return jsonify(store.list_jobs())


# ----------------------------------------------------------------------------
# Performance evaluation
# ----------------------------------------------------------------------------
@app.route("/jobs/<job_id>/benchmark", methods=["POST"])
def job_benchmark(job_id):
    j = store.get_job(job_id) or abort(404)
    sizes = sorted({int(s) for s in request.form.getlist("sizes")} | {1})
    repeats = max(1, min(5, int(request.form.get("repeats", 3))))
    params = dict(j.get("params", {}))
    rep = int(request.form.get("replicate") or params.get("replicate", 1))
    if rep > 1:
        params["replicate"] = rep
    b = {"id": store.new_id("bench"), "type": j["type"], "dataset_id": j["dataset_id"],
         "dataset_name": j.get("dataset_name"), "params": params, "sizes": sizes, "repeats": repeats,
         "base_job": job_id, "created": store.now_iso(), "job_ids": [],
         "label": request.form.get("label") or f"{TASK_INFO[j['type']][0]} on {j.get('dataset_name')}"}
    store.save_benchmark(b)
    for r in range(1, repeats + 1):          # interleave sizes so every size sees similar conditions
        for n in sizes:
            nj = runner.submit(j["type"], j["dataset_id"], params, n, bench_id=b["id"], repeat=r)
            b["job_ids"].append(nj["id"])
    store.save_benchmark(b)
    flash(f"Benchmark started: {len(b['job_ids'])} runs ({repeats} × sizes {sizes}).", "success")
    return redirect(url_for("performance_detail", bid=b["id"]))


@app.route("/performance")
def performance():
    bs = store.list_benchmarks()
    return render_template("performance.html", benches=[(b, store.benchmark_summary(b)) for b in bs])


@app.route("/performance/<bid>")
def performance_detail(bid):
    b = store.get_benchmark(bid) or abort(404)
    return render_template("performance_detail.html", b=b, s=store.benchmark_summary(b),
                           jobs=sorted(store.list_jobs(bench_id=bid), key=lambda j: j["created"]))


@app.route("/performance/<bid>/csv")
def performance_csv(bid):
    b = store.get_benchmark(bid) or abort(404)
    s = store.benchmark_summary(b)
    lines = ["cluster_size,runs,run_times_sec,avg_time_sec,speedup,efficiency"]
    for r in s["rows"]:
        lines.append(",".join([str(r["n"]), str(r["runs"]), '"' + " | ".join(map(str, r["times"])) + '"',
                               f"{r['avg']:.3f}" if r["avg"] else "", f"{r['speedup']:.3f}" if r["speedup"] else "",
                               f"{r['efficiency']:.3f}" if r["efficiency"] else ""]))
    return send_file(io.BytesIO("\n".join(lines).encode()), as_attachment=True,
                     download_name=f"benchmark_{bid}.csv", mimetype="text/csv")


@app.route("/performance/<bid>/delete", methods=["POST"])
def performance_delete(bid):
    p = path("benchmarks", f"{bid}.json")
    if os.path.exists(p):
        os.remove(p)
    store.volume.delete(f"benchmarks/{bid}.json")
    return redirect(url_for("performance"))


@app.route("/health")
def health():
    return {"ok": True, "volume": store.volume.enabled, "runner_job": runner.RUNNER_JOB_ID, "queue": runner.queue_length()}


@app.errorhandler(413)
def too_large(_):
    flash("The file is larger than the upload limit.", "danger")
    return redirect(url_for("datasets"))


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("DATABRICKS_APP_PORT", 8000)), debug=False, threaded=True)
