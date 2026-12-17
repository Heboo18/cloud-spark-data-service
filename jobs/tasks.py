"""PySpark code for the operations of the service.

Every function gets the Spark DataFrame of the dataset and the parameters chosen by the
user, and returns a dictionary with the results that the web app shows:
    summary  - one sentence
    metrics  - main numbers
    tables   - list of tables  {title, columns, rows}
    charts   - list of charts  {type, title, labels, series}
The CSV files written into ctx.out_dir can be downloaded from the app.
"""
import os

import pandas as pd
from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.feature import StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common import clean_names

NUMERIC_TYPES = (T.IntegerType, T.LongType, T.ShortType, T.FloatType, T.DoubleType, T.DecimalType)


def is_numeric(df, column):
    return isinstance(df.schema[column].dataType, NUMERIC_TYPES)


def rnd(value, digits=4):
    """Round numbers for display (None stays None)."""
    try:
        return round(float(value), digits)
    except (TypeError, ValueError):
        return value


def to_rows(pdf):
    """pandas DataFrame -> list of rows that can be stored as JSON."""
    rows = []
    for record in pdf.itertuples(index=False):
        row = []
        for v in record:
            if hasattr(v, "__len__") and not isinstance(v, str):
                v = ", ".join(map(str, v))          # lists of items
            elif isinstance(v, float):
                v = None if pd.isna(v) else round(v, 4)
            elif hasattr(v, "item") and not hasattr(v, "__len__"):
                v = v.item()                                # numpy number -> Python number
                v = round(v, 4) if isinstance(v, float) else v
            elif v is not None and not isinstance(v, (int, str)):
                v = str(v)
            row.append(v)
        rows.append(row)
    return rows


def save_csv(pdf, ctx, name):
    pdf = pdf.copy()
    for c in pdf.columns:
        pdf[c] = pdf[c].map(lambda v: "; ".join(map(str, v)) if hasattr(v, "__len__") and not isinstance(v, str) else v)
    pdf.to_csv(os.path.join(ctx.out_dir, name), index=False)
    ctx.files.append(name)


# ----------------------------------------------------------------------------
# Load the dataset from the cloud storage (Unity Catalog volume)
# ----------------------------------------------------------------------------
def load_dataset(spark, meta, data_root, partitions):
    file_path = os.path.join(data_root, meta["path"])
    if meta["format"] == "csv":
        df = (spark.read.option("header", True).option("inferSchema", True)
              .option("sep", meta.get("sep", ",")).option("escape", '"').csv(file_path))
    elif meta["format"] == "json":
        df = spark.read.json(file_path)
    else:
        df = spark.read.parquet(file_path)
    df = df.toDF(*clean_names(df.columns))     # column names without spaces/special characters
    # The number of partitions = number of parallel workers chosen by the user
    return df.repartition(int(partitions))


# ----------------------------------------------------------------------------
# 1) Inspection: data measures computed with Spark
# ----------------------------------------------------------------------------
def inspect(spark, df, params, ctx):
    n_rows = df.count()
    columns = df.columns

    # one Spark aggregation that computes the measures of all columns
    exprs = []
    for c in columns:
        exprs.append(F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(f"{c}__missing"))
        exprs.append(F.approx_count_distinct(c).alias(f"{c}__distinct"))
        if is_numeric(df, c):
            exprs += [F.min(c).alias(f"{c}__min"), F.max(c).alias(f"{c}__max"), F.mean(c).alias(f"{c}__mean")]
    stats = df.agg(*exprs).collect()[0].asDict()
    duplicates = n_rows - df.dropDuplicates().count()

    rows = []
    total_missing = 0
    for c in columns:
        missing = int(stats[f"{c}__missing"] or 0)
        total_missing += missing
        rows.append([c, df.schema[c].dataType.simpleString(), missing,
                     rnd(100 * missing / n_rows if n_rows else 0, 2), int(stats[f"{c}__distinct"] or 0),
                     rnd(stats.get(f"{c}__min")), rnd(stats.get(f"{c}__max")), rnd(stats.get(f"{c}__mean"))])
    table = pd.DataFrame(rows, columns=["Column", "Type", "Missing", "Missing %", "Distinct",
                                        "Min", "Max", "Mean"])
    save_csv(table, ctx, "data_measures.csv")

    preview = df.limit(10).toPandas()
    return {
        "summary": f"{n_rows:,} rows, {len(columns)} columns, {total_missing:,} missing values, "
                   f"{duplicates:,} duplicate rows.",
        "metrics": {"Rows": n_rows, "Columns": len(columns), "Missing values": total_missing,
                    "Duplicate rows": duplicates,
                    "Size (MB)": rnd(ctx.dataset.get("size_bytes", 0) / 1e6, 2)},
        "tables": [{"title": "Measures of each column", "columns": list(table.columns), "rows": to_rows(table)},
                   {"title": "First 10 rows", "columns": list(preview.columns), "rows": to_rows(preview)}],
        "charts": [{"type": "bar", "title": "Missing values per column", "labels": columns,
                    "series": [{"name": "Missing", "data": [r[2] for r in rows]}]}],
    }


# ----------------------------------------------------------------------------
# 2) Preparation: missing values and duplicate rows
# ----------------------------------------------------------------------------
def prepare(spark, df, params, ctx):
    missing_option = params.get("missing", "none")     # none | drop | fill
    remove_duplicates = bool(params.get("dedup"))
    if missing_option == "none" and not remove_duplicates:
        raise ValueError("Choose at least one preparation operation.")

    rows_before = df.count()
    steps = []

    if missing_option == "drop":
        n = df.count()
        df = df.dropna()
        steps.append(["Remove rows with missing values", n, df.count()])
    elif missing_option == "fill":
        # numbers -> column mean, text -> most frequent value
        fill_values = {}
        for c in df.columns:
            if is_numeric(df, c):
                mean = df.agg(F.mean(c)).collect()[0][0]
                if mean is not None:
                    fill_values[c] = float(mean) if isinstance(df.schema[c].dataType, (T.FloatType, T.DoubleType)) else int(round(mean))
            elif isinstance(df.schema[c].dataType, T.StringType):
                top = df.where(F.col(c).isNotNull()).groupBy(c).count().orderBy(F.desc("count")).first()
                if top:
                    fill_values[c] = top[0]
        n = df.count()
        df = df.fillna(fill_values)
        steps.append(["Fill missing values (mean / most frequent)", n, df.count()])

    if remove_duplicates:
        n = df.count()
        df = df.dropDuplicates()
        steps.append(["Remove duplicate rows", n, df.count()])

    # save the prepared data as a new Parquet dataset in the volume
    out_path = os.path.join("datasets", ctx.new_dataset_id, "data")
    df.write.mode("overwrite").parquet(os.path.join(ctx.data_root, out_path))
    prepared = spark.read.parquet(os.path.join(ctx.data_root, out_path))
    rows_after = prepared.count()
    missing_after = prepared.agg(*[F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)) for c in prepared.columns]
                                 ).collect()[0]
    ctx.new_dataset = {"path": out_path, "format": "parquet", "rows": rows_after,
                       "columns": [{"name": f.name, "type": f.dataType.simpleString()} for f in prepared.schema.fields]}
    return {
        "summary": f"Prepared data saved as a new dataset: {rows_before:,} rows before, {rows_after:,} rows after.",
        "metrics": {"Rows before": rows_before, "Rows after": rows_after,
                    "Missing values after": int(sum(v or 0 for v in missing_after))},
        "tables": [{"title": "Operations", "columns": ["Operation", "Rows before", "Rows after"], "rows": steps}],
        "charts": [{"type": "bar", "title": "Rows before and after", "labels": ["Before", "After"],
                    "series": [{"name": "Rows", "data": [rows_before, rows_after]}]}],
    }


# ----------------------------------------------------------------------------
# 3) Classification (supervised learning) with Random Forest
# ----------------------------------------------------------------------------
def classification(spark, df, params, ctx):
    label = params["label_col"]
    features = [c for c in params["feature_cols"] if c != label and is_numeric(df, c)]
    if not features:
        raise ValueError("Choose at least one numeric feature column.")

    data = df.select(label, *features).dropna()
    data = data.withColumn(label, F.col(label).cast("string"))
    train, test = data.randomSplit([0.8, 0.2], seed=42)

    pipeline = Pipeline(stages=[
        StringIndexer(inputCol=label, outputCol="label", handleInvalid="skip"),
        VectorAssembler(inputCols=features, outputCol="features"),
        RandomForestClassifier(featuresCol="features", labelCol="label",
                               numTrees=int(params.get("num_trees", 20)), maxDepth=10, seed=42),
    ])
    model = pipeline.fit(train)
    predictions = model.transform(test)

    evaluator = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction")
    accuracy = evaluator.evaluate(predictions, {evaluator.metricName: "accuracy"})
    f1 = evaluator.evaluate(predictions, {evaluator.metricName: "f1"})

    # confusion matrix
    classes = model.stages[0].labels
    counts = predictions.groupBy("label", "prediction").count().collect()
    matrix = [[0] * len(classes) for _ in classes]
    for r in counts:
        matrix[int(r["label"])][int(r["prediction"])] = r["count"]

    importances = sorted(zip(features, model.stages[-1].featureImportances.toArray()), key=lambda t: -t[1])[:10]
    sample = predictions.select(label, F.col("prediction").cast("int").alias("predicted_index")).limit(200).toPandas()
    sample["predicted_class"] = sample["predicted_index"].map(lambda i: classes[i])
    save_csv(sample.drop(columns=["predicted_index"]), ctx, "predictions.csv")

    return {
        "summary": f"Random Forest predicts '{label}' with accuracy {accuracy:.3f} on the test data.",
        "metrics": {"Accuracy": rnd(accuracy), "F1 score": rnd(f1), "Train rows": train.count(),
                    "Test rows": test.count(), "Classes": len(classes)},
        "tables": [{"title": "Confusion matrix (rows = actual, columns = predicted)",
                    "columns": ["Actual \\ Predicted"] + classes,
                    "rows": [[classes[i]] + matrix[i] for i in range(len(classes))]}],
        "charts": [{"type": "bar", "title": "Top 10 important features",
                    "labels": [t[0] for t in importances],
                    "series": [{"name": "Importance", "data": [rnd(t[1]) for t in importances]}]}],
    }


# ----------------------------------------------------------------------------
# 4) Clustering (unsupervised learning) with K-Means
# ----------------------------------------------------------------------------
def clustering(spark, df, params, ctx):
    features = [c for c in params["feature_cols"] if is_numeric(df, c)]
    if len(features) < 2:
        raise ValueError("K-Means needs at least two numeric columns.")
    k = int(params.get("k", 4))

    data = df.select(*features).dropna()
    data = VectorAssembler(inputCols=features, outputCol="raw").transform(data)
    data = StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True).fit(data).transform(data)

    model = KMeans(k=k, seed=42, featuresCol="features").fit(data)
    clustered = model.transform(data)
    silhouette = ClusteringEvaluator(featuresCol="features").evaluate(clustered)

    profile = (clustered.groupBy("prediction").agg(F.count("*").alias("size"), *[F.avg(c).alias(c) for c in features])
               .orderBy("prediction").toPandas().rename(columns={"prediction": "cluster"}))
    save_csv(profile, ctx, "clusters.csv")

    return {
        "summary": f"K-Means divided the data into {k} clusters (silhouette score {silhouette:.3f}).",
        "metrics": {"Clusters (k)": k, "Rows": int(profile["size"].sum()), "Silhouette": rnd(silhouette)},
        "tables": [{"title": "Size and average values of each cluster", "columns": list(profile.columns),
                    "rows": to_rows(profile)}],
        "charts": [{"type": "bar", "title": "Number of rows in each cluster",
                    "labels": [f"Cluster {c}" for c in profile["cluster"]],
                    "series": [{"name": "Rows", "data": [int(s) for s in profile["size"]]}]}],
    }


# ----------------------------------------------------------------------------
# 5) Frequent itemsets and association rules (Apriori idea, Spark DataFrames)
#    Items that are often bought together, e.g. "if A then B".
# ----------------------------------------------------------------------------
def association_rules(spark, df, params, ctx):
    transaction, item = params["transaction_col"], params["item_col"]
    min_support = float(params.get("min_support", 0.02))
    min_confidence = float(params.get("min_confidence", 0.3))

    # one row per (transaction, item), without repetitions
    pairs_input = (df.select(F.col(transaction).cast("string").alias("t"),
                             F.trim(F.col(item).cast("string")).alias("item"))
                   .dropna().where(F.col("item") != "").dropDuplicates())
    n_transactions = pairs_input.select("t").distinct().count()
    min_count = min_support * n_transactions

    # Step 1: frequent single items  (support = transactions with the item / all transactions)
    item_counts = pairs_input.groupBy("item").count().where(F.col("count") >= min_count)
    frequent = pairs_input.join(item_counts.select("item"), "item")

    # Step 2: frequent pairs of items bought in the same transaction
    a, b = frequent.alias("a"), frequent.alias("b")
    pair_counts = (a.join(b, (F.col("a.t") == F.col("b.t")) & (F.col("a.item") < F.col("b.item")))
                   .groupBy(F.col("a.item").alias("item_a"), F.col("b.item").alias("item_b")).count()
                   .where(F.col("count") >= min_count))

    # Step 3: rules A -> B and B -> A with confidence and lift
    counts = item_counts.select(F.col("item"), F.col("count").alias("item_count"))
    def rules_from(left, right):
        return (pair_counts.select(F.col(left).alias("if_item"), F.col(right).alias("then_item"), "count")
                .join(counts.withColumnRenamed("item", "if_item").withColumnRenamed("item_count", "if_count"), "if_item")
                .join(counts.withColumnRenamed("item", "then_item").withColumnRenamed("item_count", "then_count"), "then_item"))
    rules = rules_from("item_a", "item_b").unionByName(rules_from("item_b", "item_a"))
    rules = (rules.withColumn("confidence", F.col("count") / F.col("if_count"))
             .withColumn("lift", F.col("confidence") / (F.col("then_count") / F.lit(n_transactions)))
             .where(F.col("confidence") >= min_confidence))

    top_items = item_counts.orderBy(F.desc("count")).limit(10).toPandas()
    top_pairs = pair_counts.orderBy(F.desc("count")).limit(20).toPandas()
    top_rules = (rules.orderBy(F.desc("confidence")).limit(20)
                 .select("if_item", "then_item", "confidence", "lift").toPandas())
    for t in (top_items, top_pairs):
        t["support"] = t["count"] / n_transactions
    save_csv(top_pairs, ctx, "frequent_pairs.csv")
    save_csv(top_rules, ctx, "association_rules.csv")

    return {
        "summary": f"{n_transactions:,} transactions analysed: {len(top_rules)} rules shown "
                   f"(min support {min_support}, min confidence {min_confidence}).",
        "metrics": {"Transactions": n_transactions, "Frequent items": item_counts.count(),
                    "Frequent pairs": pair_counts.count(), "Rules": rules.count()},
        "tables": [{"title": "Items most often bought together", "columns": ["Item A", "Item B", "Transactions", "Support"],
                    "rows": to_rows(top_pairs[["item_a", "item_b", "count", "support"]])},
                   {"title": "Association rules (if A is bought, B is also bought)", "columns": ["If", "Then", "Confidence", "Lift"],
                    "rows": to_rows(top_rules)}],
        "charts": [{"type": "bar", "title": "Most frequent items", "labels": list(top_items["item"]),
                    "series": [{"name": "Transactions", "data": [int(c) for c in top_items["count"]]}]}],
    }


# ----------------------------------------------------------------------------
# 6) Time-based aggregation
# ----------------------------------------------------------------------------
def time_aggregation(spark, df, params, ctx):
    date_col, value_col = params["date_col"], params.get("value_col")
    period = params.get("granularity", "month")          # day | month | year

    data = df.withColumn("date", F.to_timestamp(F.col(date_col))).where(F.col("date").isNotNull())
    data = data.withColumn("period", F.date_trunc(period, "date"))
    value = F.col(value_col).cast("double") if value_col else F.lit(1.0)
    result = (data.groupBy("period").agg(F.count("*").alias("records"), F.sum(value).alias("total"),
                                         F.avg(value).alias("average"))
              .orderBy("period").toPandas())
    if result.empty:
        raise ValueError(f"No dates could be read from column '{date_col}'.")
    result["period"] = result["period"].dt.strftime("%Y-%m-%d")
    if (result["total"] % 1 == 0).all():                  # whole numbers (e.g. quantities) without decimals
        result["total"] = result["total"].astype(int)
    result["average"] = result["average"].round(2)
    save_csv(result, ctx, f"total_per_{period}.csv")

    best = result.loc[result["total"].idxmax()]
    name = value_col or "records"
    return {
        "summary": f"{len(result)} {period}s from {result['period'].iloc[0]} to {result['period'].iloc[-1]}; "
                   f"highest total of {name} in {best['period']}.",
        "metrics": {"Periods": len(result), "Records": int(result["records"].sum()),
                    "Grand total": int(result["total"].sum()) if result["total"].dtype.kind == "i" else rnd(result["total"].sum(), 2), "Best period": best["period"]},
        "tables": [{"title": f"Total {name} per {period}", "columns": ["Period", "Records", "Total", "Average"],
                    "rows": to_rows(result)}],
        "charts": [{"type": "line", "title": f"Total {name} per {period}", "labels": list(result["period"]),
                    "series": [{"name": "Total", "data": [rnd(v, 2) for v in result["total"]]}]}],
    }


TASKS = {
    "inspect": inspect,
    "prepare": prepare,
    "classification": classification,
    "clustering": clustering,
    "fpgrowth": association_rules,
    "time_aggregation": time_aggregation,
}
