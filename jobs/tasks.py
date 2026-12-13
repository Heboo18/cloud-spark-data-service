"""Spark/PySpark implementations of every job type offered by the service.

Each task function receives (spark, df, params, ctx) and returns a result dict:
  {
    "summary": str,                      # one-line human summary
    "metrics": {name: value},            # key numbers shown as cards
    "tables":  [{"title", "columns", "rows"}],
    "charts":  [{"type", "title", "labels", "series":[{"name","data"}]}],
    "files":   [file names written into ctx.out_dir],
  }
"""
import math
import os

import pandas as pd

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.feature import (Imputer, OneHotEncoder, PCA, StandardScaler,
                                StringIndexer, VectorAssembler)
from pyspark.ml.fpm import FPGrowth
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common import clean_names

NUMERIC = (T.ByteType, T.ShortType, T.IntegerType, T.LongType, T.FloatType,
           T.DoubleType, T.DecimalType)


# ----------------------------------------------------------------------------
# Loading
# ----------------------------------------------------------------------------
def load_dataset(spark, meta, data_root, replicate=1, partitions=None):
    """Read a dataset from the Unity Catalog volume and spread it over `partitions` partitions."""
    p = os.path.join(data_root, meta["path"])
    fmt = meta["format"]
    if fmt == "csv":
        df = (spark.read.option("header", meta.get("header", True)).option("inferSchema", True)
              .option("sep", meta.get("sep", ",")).option("escape", '"').csv(p))
        if meta.get("column_names"):
            df = df.toDF(*meta["column_names"])
    elif fmt == "json":
        df = spark.read.json(p)
        if df.columns == ["_corrupt_record"]:
            df = spark.read.option("multiLine", True).json(p)
    elif fmt == "parquet":
        df = spark.read.parquet(p)
    else:
        raise ValueError(f"Unsupported format: {fmt}")
    df = df.toDF(*clean_names(df.columns))
    replicate = int(replicate or 1)
    if replicate > 1:
        # Enlarges the data for scalability experiments (same rows repeated).
        df = df.crossJoin(spark.range(replicate).withColumnRenamed("id", "_rep")).drop("_rep")
    if partitions:
        df = df.repartition(int(partitions))
    return df


def is_numeric(df, c):
    return isinstance(df.schema[c].dataType, NUMERIC)


def _num(v, nd=4):
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return str(v)
    if math.isnan(f) or math.isinf(f):
        return None
    return round(f, nd)


def _is_seq(v):
    return hasattr(v, "__len__") and not isinstance(v, (str, bytes, dict))


def _rows(pdf, nd=4):
    out = []
    for rec in pdf.itertuples(index=False):
        row = []
        for v in rec:
            if _is_seq(v):
                row.append(", ".join(map(str, v)))
            elif isinstance(v, (int, float)):
                row.append(_num(v, nd))
            elif v is None:
                row.append(None)
            else:
                row.append(str(v))
        out.append(row)
    return out


def _save_csv(pdf, ctx, name):
    pdf = pdf.copy()
    for c in pdf.columns:
        if pdf[c].map(_is_seq).any():
            pdf[c] = pdf[c].map(lambda v: "; ".join(map(str, v)) if _is_seq(v) else v)
    pdf.to_csv(os.path.join(ctx.out_dir, name), index=False)
    ctx.files.append(name)


def _require(params, *keys):
    for k in keys:
        if not params.get(k):
            raise ValueError(f"Missing parameter: {k}")


def _cols(params, key):
    v = params.get(key) or []
    if isinstance(v, str):
        v = [x.strip() for x in v.split(",") if x.strip()]
    return v


# ----------------------------------------------------------------------------
# 1) Inspection: descriptive statistics before processing
# ----------------------------------------------------------------------------
def inspect(spark, df, params, ctx):
    n_rows = df.count()
    cols = df.columns
    num_cols = [c for c in cols if is_numeric(df, c)]

    exprs = []
    for c in cols:
        col = F.col(c)
        if c in num_cols:
            missing = F.sum(F.when(col.isNull() | F.isnan(col.cast("double")), 1).otherwise(0))
            exprs += [missing.alias(f"{c}__miss"),
                      F.sum(F.when(col == 0, 1).otherwise(0)).alias(f"{c}__zero"),
                      F.min(col).alias(f"{c}__min"), F.max(col).alias(f"{c}__max"),
                      F.mean(col).alias(f"{c}__mean"), F.stddev(col).alias(f"{c}__std")]
        else:
            missing = F.sum(F.when(col.isNull() | (F.trim(col.cast("string")) == ""), 1).otherwise(0))
            exprs += [missing.alias(f"{c}__miss"),
                      F.min(col.cast("string")).alias(f"{c}__min"),
                      F.max(col.cast("string")).alias(f"{c}__max")]
        exprs.append(F.approx_count_distinct(col).alias(f"{c}__distinct"))
    agg = df.agg(*exprs).collect()[0].asDict()

    n_distinct_rows = df.dropDuplicates().count()
    rows, total_missing = [], 0
    for c in cols:
        miss = int(agg.get(f"{c}__miss") or 0)
        total_missing += miss
        rows.append([
            c, df.schema[c].dataType.simpleString(), miss,
            _num(100.0 * miss / n_rows if n_rows else 0, 2),
            int(agg.get(f"{c}__zero") or 0) if c in num_cols else None,
            int(agg.get(f"{c}__distinct") or 0),
            _num(agg.get(f"{c}__min")), _num(agg.get(f"{c}__max")),
            _num(agg.get(f"{c}__mean")) if c in num_cols else None,
            _num(agg.get(f"{c}__std")) if c in num_cols else None,
        ])

    tables = [{
        "title": "Column statistics",
        "columns": ["Column", "Type", "Missing", "Missing %", "Zeros", "Distinct (approx)",
                    "Min", "Max", "Mean", "Std dev"],
        "rows": rows,
    }]
    charts = [{
        "type": "bar", "title": "Missing values per column",
        "labels": cols, "series": [{"name": "Missing", "data": [r[2] for r in rows]}],
    }]

    # Correlation between numeric features (limited to keep the matrix readable)
    corr_cols = num_cols[:12]
    if len(corr_cols) >= 2:
        pairs = [(a, b) for i, a in enumerate(corr_cols) for b in corr_cols[i + 1:]]
        cr = df.agg(*[F.corr(F.col(a).cast("double"), F.col(b).cast("double")).alias(f"{a}__{b}")
                      for a, b in pairs]).collect()[0].asDict()
        m = {c: {c: 1.0} for c in corr_cols}
        for a, b in pairs:
            m[a][b] = m[b][a] = cr.get(f"{a}__{b}")
        tables.append({
            "title": "Pearson correlation (numeric columns)",
            "columns": [""] + corr_cols,
            "rows": [[a] + [_num(m[a][b], 3) for b in corr_cols] for a in corr_cols],
        })

    preview = df.limit(20).toPandas()
    tables.append({"title": "Preview (first 20 rows)", "columns": list(preview.columns),
                   "rows": _rows(preview)})
    _save_csv(pd.DataFrame(rows, columns=tables[0]["columns"]), ctx, "column_statistics.csv")

    return {
        "summary": f"{n_rows:,} rows × {len(cols)} columns, {total_missing:,} missing cells, "
                   f"{n_rows - n_distinct_rows:,} duplicate rows.",
        "metrics": {"Rows": n_rows, "Columns": len(cols), "Numeric columns": len(num_cols),
                    "Missing cells": total_missing, "Duplicate rows": n_rows - n_distinct_rows,
                    "File size (MB)": _num(ctx.dataset.get("size_bytes", 0) / 1e6, 2)},
        "tables": tables, "charts": charts,
    }


# ----------------------------------------------------------------------------
# 2) Preparation: missing values, duplicates, scaling, column removal
# ----------------------------------------------------------------------------
def prepare(spark, df, params, ctx):
    drop_cols = [c for c in _cols(params, "drop_columns") if c in df.columns]
    missing = params.get("missing", "none")       # none | drop | mean | median | mode
    dedup = bool(params.get("dedup"))
    scale = params.get("scale", "none")           # none | minmax | standard
    keep_unscaled = set(_cols(params, "scale_exclude"))

    steps = []
    rows_before = df.count()
    if drop_cols:
        df = df.drop(*drop_cols)
        steps.append(["Drop columns", ", ".join(drop_cols), rows_before, rows_before])

    num_cols = [c for c in df.columns if is_numeric(df, c)]
    str_cols = [c for c in df.columns if c not in num_cols]

    def null_count(d):
        e = [F.sum(F.when(F.col(c).isNull() | (F.isnan(F.col(c).cast("double")) if c in num_cols else F.lit(False)), 1)
                   .otherwise(0)).alias(c) for c in d.columns]
        r = d.agg(*e).collect()[0].asDict()
        return int(sum(v or 0 for v in r.values()))

    nulls_before = null_count(df)
    n = df.count()
    if missing == "drop":
        df = df.dropna()
        n2 = df.count()
        steps.append(["Drop rows with missing values", f"{nulls_before:,} missing cells", n, n2])
    elif missing in ("mean", "median", "mode"):
        if num_cols:
            df = df.select(*[F.col(c).cast("double").alias(c) if c in num_cols else F.col(c) for c in df.columns])
            imp = Imputer(inputCols=num_cols, outputCols=num_cols, strategy=missing)
            df = imp.fit(df).transform(df)
        fills = {}
        for c in str_cols:
            top = (df.where(F.col(c).isNotNull()).groupBy(c).count()
                   .orderBy(F.desc("count")).limit(1).collect())
            if top:
                fills[c] = str(top[0][0])
        if fills:
            df = df.fillna(fills)
        n2 = df.count()
        steps.append([f"Impute missing values ({missing}; text columns: most frequent value)",
                      f"{nulls_before:,} missing cells", n, n2])
    nulls_after = null_count(df)

    if dedup:
        n = df.count()
        df = df.dropDuplicates()
        n2 = df.count()
        steps.append(["Remove duplicate rows", f"{n - n2:,} duplicates removed", n, n2])

    if scale in ("minmax", "standard"):
        sc = [c for c in df.columns if is_numeric(df, c) and c not in keep_unscaled]
        if sc:
            st = df.agg(*[F.min(c).alias(f"{c}__mn") for c in sc], *[F.max(c).alias(f"{c}__mx") for c in sc],
                        *[F.mean(c).alias(f"{c}__mu") for c in sc], *[F.stddev(c).alias(f"{c}__sd") for c in sc]
                        ).collect()[0].asDict()
            out = []
            for c in df.columns:
                if c not in sc:
                    out.append(F.col(c))
                    continue
                if scale == "minmax":
                    lo, hi = st[f"{c}__mn"], st[f"{c}__mx"]
                    rng = (hi - lo) if (hi is not None and lo is not None and hi != lo) else 1.0
                    out.append(((F.col(c) - F.lit(lo or 0)) / F.lit(rng)).alias(c))
                else:
                    mu, sd = st[f"{c}__mu"] or 0.0, st[f"{c}__sd"] or 1.0
                    out.append(((F.col(c) - F.lit(mu)) / F.lit(sd if sd else 1.0)).alias(c))
            df = df.select(*out)
            n = df.count()
            steps.append([f"Scale numeric columns ({scale})", f"{len(sc)} columns", n, n])

    if not steps:
        raise ValueError("Choose at least one preparation operation.")

    out_rel = os.path.join("datasets", ctx.new_dataset_id, "data")
    out_abs = os.path.join(ctx.data_root, out_rel)
    df.write.mode("overwrite").parquet(out_abs)
    final = spark.read.parquet(out_abs)
    rows_after = final.count()
    ctx.new_dataset = {
        "path": out_rel, "format": "parquet",
        "columns": [{"name": f.name, "type": f.dataType.simpleString()} for f in final.schema.fields],
        "rows": rows_after,
    }
    preview = final.limit(20).toPandas()
    return {
        "summary": f"Prepared dataset saved as Parquet: {rows_before:,} → {rows_after:,} rows, "
                   f"missing cells {nulls_before:,} → {nulls_after:,}.",
        "metrics": {"Rows before": rows_before, "Rows after": rows_after,
                    "Missing before": nulls_before, "Missing after": nulls_after,
                    "Columns after": len(final.columns)},
        "tables": [{"title": "Preparation steps and their effect",
                    "columns": ["Operation", "Details", "Rows before", "Rows after"], "rows": steps},
                   {"title": "Preview of prepared data", "columns": list(preview.columns),
                    "rows": _rows(preview)}],
        "charts": [{"type": "bar", "title": "Rows and missing cells before/after",
                    "labels": ["Rows", "Missing cells"],
                    "series": [{"name": "Before", "data": [rows_before, nulls_before]},
                               {"name": "After", "data": [rows_after, nulls_after]}]}],
    }


# ----------------------------------------------------------------------------
# Feature pipeline shared by the ML tasks
# ----------------------------------------------------------------------------
def _feature_stages(df, feature_cols, out="features"):
    stages, inputs = [], []
    for c in feature_cols:
        if is_numeric(df, c):
            inputs.append(c)
        else:
            stages += [StringIndexer(inputCol=c, outputCol=f"{c}__idx", handleInvalid="keep"),
                       OneHotEncoder(inputCols=[f"{c}__idx"], outputCols=[f"{c}__ohe"], handleInvalid="keep")]
            inputs.append(f"{c}__ohe")
    stages.append(VectorAssembler(inputCols=inputs, outputCol=out, handleInvalid="skip"))
    return stages


def _vector_names(df, col, size):
    attrs = df.schema[col].metadata.get("ml_attr", {}).get("attrs", {})
    names = {}
    for group in attrs.values():
        for a in group:
            names[a["idx"]] = a["name"]
    return [names.get(i, f"f{i}") for i in range(size)]


# ----------------------------------------------------------------------------
# 3) Classification (supervised)
# ----------------------------------------------------------------------------
def classification(spark, df, params, ctx):
    _require(params, "label_col", "feature_cols")
    label = params["label_col"]
    feats = [c for c in _cols(params, "feature_cols") if c != label]
    algo = params.get("algorithm", "random_forest")
    test_ratio = float(params.get("test_ratio", 0.2))
    seed = int(params.get("seed", 42))

    df = df.select(label, *feats).dropna(subset=[label])
    df = df.withColumn(label, F.col(label).cast("string"))
    stages = [StringIndexer(inputCol=label, outputCol="label", handleInvalid="skip")]
    stages += _feature_stages(df, feats, "raw_features")
    if algo == "logistic_regression":
        stages += [StandardScaler(inputCol="raw_features", outputCol="features"),
                   LogisticRegression(featuresCol="features", labelCol="label",
                                      maxIter=int(params.get("max_iter", 50)), regParam=0.01)]
    else:
        stages += [RandomForestClassifier(featuresCol="raw_features", labelCol="label",
                                          numTrees=int(params.get("num_trees", 30)),
                                          maxDepth=int(params.get("max_depth", 10)), seed=seed)]

    train, test = df.randomSplit([1 - test_ratio, test_ratio], seed=seed)
    model = Pipeline(stages=stages).fit(train)
    pred = model.transform(test)

    ev = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction")
    m = {k: ev.evaluate(pred, {ev.metricName: k})
         for k in ("accuracy", "f1", "weightedPrecision", "weightedRecall")}
    n_train, n_test = train.count(), pred.count()

    labels = model.stages[0].labels
    cm = pred.groupBy("label", "prediction").count().collect()
    k = len(labels)
    mat = [[0] * k for _ in range(k)]
    for r in cm:
        i, j = int(r["label"]), int(r["prediction"])
        if i < k and j < k:
            mat[i][j] = r["count"]
    per_class = []
    for i, name in enumerate(labels):
        tp = mat[i][i]
        prec = tp / sum(mat[r][i] for r in range(k)) if sum(mat[r][i] for r in range(k)) else 0
        rec = tp / sum(mat[i]) if sum(mat[i]) else 0
        f1 = 2 * prec * rec / (prec + rec) if prec + rec else 0
        per_class.append([name, sum(mat[i]), _num(prec), _num(rec), _num(f1)])

    tables = [
        {"title": "Per-class results (test set)",
         "columns": ["Class", "Support", "Precision", "Recall", "F1"], "rows": per_class},
        {"title": "Confusion matrix (rows = actual, columns = predicted)",
         "columns": ["Actual \\ Predicted"] + labels,
         "rows": [[labels[i]] + mat[i] for i in range(k)]},
    ]
    charts = []
    clf = model.stages[-1]
    names = _vector_names(pred, "raw_features", clf.numFeatures)
    if algo == "random_forest":
        imp = list(clf.featureImportances.toArray())
        top = sorted(zip(names, imp), key=lambda t: -t[1])[:15]
        charts.append({"type": "bar", "title": "Top feature importances (Random Forest)",
                       "labels": [t[0] for t in top], "series": [{"name": "Importance", "data": [_num(t[1]) for t in top]}]})
        tables.append({"title": "Feature importances", "columns": ["Feature", "Importance"],
                       "rows": [[t[0], _num(t[1])] for t in top]})
    elif clf.numClasses == 2:
        coef = list(clf.coefficients.toArray())
        top = sorted(zip(names, coef), key=lambda t: -abs(t[1]))[:15]
        charts.append({"type": "bar", "title": "Largest coefficients (Logistic Regression, scaled features)",
                       "labels": [t[0] for t in top], "series": [{"name": "Coefficient", "data": [_num(t[1]) for t in top]}]})

    sample = (pred.select(*[F.col(c) for c in [label] + feats[:8]],
                          F.col("prediction").cast("int").alias("predicted_index"))
              .limit(500).toPandas())
    sample["predicted_label"] = sample["predicted_index"].map(lambda i: labels[i] if 0 <= i < k else None)
    _save_csv(sample.drop(columns=["predicted_index"]), ctx, "predictions_sample.csv")
    algo_name = "Random Forest" if algo == "random_forest" else "Logistic Regression"
    return {
        "summary": f"{algo_name} predicting '{label}' from {len(feats)} features: "
                   f"accuracy {m['accuracy']:.3f}, F1 {m['f1']:.3f} on {n_test:,} test rows.",
        "metrics": {"Algorithm": algo_name, "Accuracy": _num(m["accuracy"]), "F1 (weighted)": _num(m["f1"]),
                    "Precision (weighted)": _num(m["weightedPrecision"]),
                    "Recall (weighted)": _num(m["weightedRecall"]),
                    "Train rows": n_train, "Test rows": n_test, "Classes": k},
        "tables": tables, "charts": charts,
    }


def _training_cost(model):
    try:
        return model.summary.trainingCost
    except Exception:
        return None


# ----------------------------------------------------------------------------
# 4) Clustering (unsupervised) with K-Means
# ----------------------------------------------------------------------------
def clustering(spark, df, params, ctx):
    _require(params, "feature_cols")
    feats = [c for c in _cols(params, "feature_cols") if is_numeric(df, c)]
    if len(feats) < 2:
        raise ValueError("K-Means needs at least two numeric feature columns.")
    k = int(params.get("k", 4))
    seed = int(params.get("seed", 42))
    evaluate_k = bool(params.get("evaluate_k"))

    df = df.select(*feats).dropna()
    prep = Pipeline(stages=[VectorAssembler(inputCols=feats, outputCol="raw", handleInvalid="skip"),
                            StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True)]
                    ).fit(df)
    data = prep.transform(df)
    n = data.count()
    ev = ClusteringEvaluator(featuresCol="features")

    charts, tables = [], []
    if evaluate_k:
        ks, sil, cost = list(range(2, 9)), [], []
        for kk in ks:
            mdl = KMeans(k=kk, seed=seed, featuresCol="features").fit(data)
            sil.append(_num(ev.evaluate(mdl.transform(data))))
            cost.append(_num(_training_cost(mdl), 1))
        charts.append({"type": "line", "title": "Silhouette score by k (higher is better)",
                       "labels": ks, "series": [{"name": "Silhouette", "data": sil}]})
        charts.append({"type": "line", "title": "Within-cluster cost by k (elbow method)",
                       "labels": ks, "series": [{"name": "Cost", "data": cost}]})
        tables.append({"title": "Choosing k", "columns": ["k", "Silhouette", "Within-cluster cost"],
                       "rows": [[ks[i], sil[i], cost[i]] for i in range(len(ks))]})

    model = KMeans(k=k, seed=seed, featuresCol="features", maxIter=int(params.get("max_iter", 30))).fit(data)
    out = model.transform(data)
    silhouette = ev.evaluate(out)

    prof = (out.groupBy("prediction").agg(F.count("*").alias("size"), *[F.avg(c).alias(c) for c in feats])
            .orderBy("prediction").toPandas())
    tables.append({"title": "Cluster profiles (mean of each feature, original units)",
                   "columns": ["Cluster", "Size"] + feats,
                   "rows": [[int(r["prediction"]), int(r["size"])] + [_num(r[c], 3) for c in feats]
                            for _, r in prof.iterrows()]})
    charts.append({"type": "bar", "title": "Cluster sizes",
                   "labels": [f"Cluster {int(c)}" for c in prof["prediction"]],
                   "series": [{"name": "Rows", "data": [int(s) for s in prof["size"]]}]})

    # 2-D projection for a scatter plot
    pca = PCA(k=2, inputCol="features", outputCol="pc").fit(out)
    frac = min(1.0, 600.0 / max(n, 1))
    pts = (pca.transform(out.sample(False, frac, seed)).select("prediction", "pc").limit(600).collect())
    series = {}
    for r in pts:
        series.setdefault(int(r["prediction"]), []).append({"x": _num(r["pc"][0], 3), "y": _num(r["pc"][1], 3)})
    charts.append({"type": "scatter", "title": "Clusters projected on 2 principal components (sample)",
                   "series": [{"name": f"Cluster {c}", "data": series[c]} for c in sorted(series)]})

    _save_csv(prof.rename(columns={"prediction": "cluster"}), ctx, "cluster_profiles.csv")
    _save_csv(out.select(*feats, F.col("prediction").alias("cluster")).limit(2000).toPandas(), ctx,
              "cluster_assignments_sample.csv")
    return {
        "summary": f"K-Means with k={k} on {len(feats)} standardized features over {n:,} rows: "
                   f"silhouette {silhouette:.3f}.",
        "metrics": {"k": k, "Rows clustered": n, "Silhouette": _num(silhouette),
                    "Within-cluster cost": _num(_training_cost(model), 1), "Features": len(feats)},
        "tables": tables, "charts": charts,
    }


# ----------------------------------------------------------------------------
# 5) Frequent itemsets and association rules with FP-Growth
# ----------------------------------------------------------------------------
def fpgrowth(spark, df, params, ctx):
    min_support = float(params.get("min_support", 0.02))
    min_conf = float(params.get("min_confidence", 0.3))
    if params.get("items_col"):
        sep = params.get("separator") or ","
        baskets = (df.select(F.split(F.col(params["items_col"]).cast("string"), sep).alias("items"))
                   .select(F.array_distinct(F.expr("filter(transform(items, x -> trim(x)), x -> x != '')")).alias("items")))
    else:
        _require(params, "transaction_col", "item_col")
        t, i = params["transaction_col"], params["item_col"]
        d = df.select(F.col(t).cast("string").alias("t"), F.trim(F.col(i).cast("string")).alias("i")).dropna()
        d = d.where(F.col("i") != "")
        baskets = d.groupBy("t").agg(F.collect_set("i").alias("items"))
    baskets = baskets.where(F.size("items") > 0)
    n_baskets = baskets.count()

    model = FPGrowth(itemsCol="items", minSupport=min_support, minConfidence=min_conf).fit(baskets)
    items = model.freqItemsets
    n_items = items.count()
    top_items = (items.withColumn("size", F.size("items")).orderBy(F.desc("freq")).limit(50).toPandas())
    top_items["support"] = top_items["freq"] / n_baskets
    rules = model.associationRules
    n_rules = rules.count()
    top_rules = rules.orderBy(F.desc("lift"), F.desc("confidence")).limit(50).toPandas()

    single = top_items[top_items["size"] == 1].head(15)
    charts = [{"type": "bar", "title": "Most frequent single items (support)",
               "labels": [", ".join(x) for x in single["items"]],
               "series": [{"name": "Support", "data": [_num(s) for s in single["support"]]}]}]
    tables = [
        {"title": "Top frequent itemsets", "columns": ["Items", "Size", "Frequency", "Support"],
         "rows": [[", ".join(r["items"]), int(r["size"]), int(r["freq"]), _num(r["support"])]
                  for _, r in top_items.iterrows()]},
        {"title": "Top association rules (by lift)",
         "columns": ["If (antecedent)", "Then (consequent)", "Confidence", "Lift", "Support"],
         "rows": [[", ".join(r["antecedent"]), ", ".join(r["consequent"]), _num(r["confidence"]),
                   _num(r["lift"]), _num(r.get("support"))] for _, r in top_rules.iterrows()]},
    ]
    _save_csv(top_items, ctx, "frequent_itemsets.csv")
    _save_csv(top_rules, ctx, "association_rules.csv")
    return {
        "summary": f"FP-Growth on {n_baskets:,} transactions found {n_items:,} frequent itemsets and "
                   f"{n_rules:,} rules (min support {min_support}, min confidence {min_conf}).",
        "metrics": {"Transactions": n_baskets, "Frequent itemsets": n_items, "Rules": n_rules,
                    "Min support": min_support, "Min confidence": min_conf},
        "tables": tables, "charts": charts,
    }


# ----------------------------------------------------------------------------
# 6) Time-based aggregation
# ----------------------------------------------------------------------------
def time_aggregation(spark, df, params, ctx):
    _require(params, "date_col")
    dcol = params["date_col"]
    vcol = params.get("value_col") or None
    gcol = params.get("group_col") or None
    gran = params.get("granularity", "month")     # day | week | month | year
    fmt = params.get("date_format") or None

    ts = F.to_timestamp(F.col(dcol).cast("string"), fmt) if fmt else F.to_timestamp(F.col(dcol))
    d = df.withColumn("_ts", ts).where(F.col("_ts").isNotNull())
    if params.get("value_expr") == "product" and params.get("value_col2"):
        d = d.withColumn("_val", F.col(vcol).cast("double") * F.col(params["value_col2"]).cast("double"))
    elif vcol:
        d = d.withColumn("_val", F.col(vcol).cast("double"))
    else:
        d = d.withColumn("_val", F.lit(1.0))
    d = d.withColumn("period", F.date_trunc(gran, "_ts"))

    agg = (d.groupBy("period").agg(F.count("*").alias("records"), F.sum("_val").alias("total"),
                                   F.avg("_val").alias("average"), F.min("_val").alias("min"),
                                   F.max("_val").alias("max"))
           .orderBy("period").toPandas())
    if agg.empty:
        raise ValueError(f"No valid dates could be parsed from column '{dcol}'.")
    agg["period"] = agg["period"].dt.strftime("%Y-%m-%d")
    agg["growth_%"] = agg["total"].pct_change() * 100
    agg["moving_avg_3"] = agg["total"].rolling(3, min_periods=1).mean()

    value_name = "Value" if not vcol else (f"{vcol} × {params['value_col2']}"
                                           if params.get("value_expr") == "product" and params.get("value_col2") else vcol)
    charts = [{"type": "line", "title": f"Total {value_name} per {gran}",
               "labels": list(agg["period"]),
               "series": [{"name": "Total", "data": [_num(v, 2) for v in agg["total"]]},
                          {"name": "3-period moving average", "data": [_num(v, 2) for v in agg["moving_avg_3"]]}]},
              {"type": "bar", "title": f"Records per {gran}", "labels": list(agg["period"]),
               "series": [{"name": "Records", "data": [int(v) for v in agg["records"]]}]}]
    tables = [{"title": f"Aggregation per {gran}",
               "columns": ["Period", "Records", "Total", "Average", "Min", "Max", "Growth %", "Moving avg (3)"],
               "rows": _rows(agg[["period", "records", "total", "average", "min", "max", "growth_%", "moving_avg_3"]], 2)}]
    _save_csv(agg, ctx, f"aggregation_per_{gran}.csv")

    if gcol:
        top = (d.groupBy(gcol).agg(F.sum("_val").alias("total")).orderBy(F.desc("total")).limit(5).toPandas())
        groups = [g for g in top[gcol].tolist()]
        by = (d.where(F.col(gcol).isin(groups)).groupBy("period", gcol).agg(F.sum("_val").alias("total"))
              .toPandas())
        by["period"] = by["period"].dt.strftime("%Y-%m-%d")
        piv = by.pivot(index="period", columns=gcol, values="total").reindex(agg["period"]).fillna(0)
        charts.append({"type": "line", "title": f"Top 5 '{gcol}' groups per {gran}",
                       "labels": list(piv.index),
                       "series": [{"name": str(g), "data": [_num(v, 2) for v in piv[g]]} for g in groups]})
        tables.append({"title": f"Top 5 groups by total ({gcol})", "columns": [gcol, "Total"],
                       "rows": [[str(r[gcol]), _num(r["total"], 2)] for _, r in top.iterrows()]})
        _save_csv(piv.reset_index(), ctx, f"top_groups_per_{gran}.csv")

    best = agg.loc[agg["total"].idxmax()]
    return {
        "summary": f"{len(agg)} {gran} periods from {agg['period'].iloc[0]} to {agg['period'].iloc[-1]}; "
                   f"highest total in {best['period']} ({best['total']:,.2f}).",
        "metrics": {"Periods": len(agg), "Records": int(agg["records"].sum()),
                    "Grand total": _num(agg["total"].sum(), 2), "Peak period": best["period"],
                    "Average per period": _num(agg["total"].mean(), 2)},
        "tables": tables, "charts": charts,
    }


TASKS = {
    "inspect": inspect,
    "prepare": prepare,
    "classification": classification,
    "clustering": clustering,
    "fpgrowth": fpgrowth,
    "time_aggregation": time_aggregation,
}
