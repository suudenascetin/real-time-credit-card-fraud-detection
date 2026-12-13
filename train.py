
import os
import sys
import json
from pathlib import Path

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array


# ==================================================
# PROJECT CONFIGURATION
# ==================================================

PROJECT_DIR = Path(__file__).resolve().parent

DATA_PATH = PROJECT_DIR / "data" / "creditcard.csv"

MODEL_PATH = PROJECT_DIR / "models" / "random_forest"

CONFIG_PATH = PROJECT_DIR / "models" / "rf_config.json"


# ==================================================
# SPARK SESSION
# ==================================================

spark = (
    SparkSession.builder
    .appName("FraudRandomForest")
    .master("local[2]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


# ==================================================
# METRIC CALCULATION
# ==================================================

def calculate_metrics(scored_rows, threshold):

    tp = 0
    fp = 0
    fn = 0
    tn = 0

    for row in scored_rows:

        actual = int(row["Class"])

        predicted = int(
            float(row["fraud_score"]) >= threshold
        )

        if actual == 1 and predicted == 1:
            tp += 1

        elif actual == 0 and predicted == 1:
            fp += 1

        elif actual == 1 and predicted == 0:
            fn += 1

        else:
            tn += 1

    precision = (
        tp / (tp + fp)
        if tp + fp else 0.0
    )

    recall = (
        tp / (tp + fn)
        if tp + fn else 0.0
    )

    f1 = (
        2 * precision * recall / (precision + recall)
        if precision + recall else 0.0
    )

    return precision, recall, f1, tp, fp, fn, tn


# ==================================================
# TRAINING PIPELINE
# ==================================================

try:

    if not DATA_PATH.exists():
        raise FileNotFoundError(
            f"Dataset not found: {DATA_PATH}"
        )

    print("Loading dataset...")

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(DATA_PATH))
    )


    # ----------------------------------------------
    # TIME-BASED DATA SPLIT
    # ----------------------------------------------

    t70, t85 = df.approxQuantile(
        "Time",
        [0.70, 0.85],
        0.001
    )

    train = df.filter(
        col("Time") <= t70
    )

    validation = df.filter(
        (col("Time") > t70)
        & (col("Time") <= t85)
    )


    # ----------------------------------------------
    # CLASS WEIGHTS
    # ----------------------------------------------

    counts = {
        row["Class"]: row["count"]
        for row in train.groupBy("Class").count().collect()
    }

    if 0 not in counts or 1 not in counts:
        raise RuntimeError(
            "Training data must contain both classes."
        )

    fraud_weight = (
        counts[0] / counts[1]
    )

    train = train.withColumn(
        "class_weight",
        when(
            col("Class") == 1,
            fraud_weight
        ).otherwise(1.0)
    )


    # ----------------------------------------------
    # FEATURE ENGINEERING
    # ----------------------------------------------

    features = (
        ["Time"]
        + [f"V{i}" for i in range(1, 29)]
        + ["Amount"]
    )

    assembler = VectorAssembler(
        inputCols=features,
        outputCol="features"
    )


    # ----------------------------------------------
    # RANDOM FOREST
    # ----------------------------------------------

    rf = RandomForestClassifier(
        featuresCol="features",
        labelCol="Class",
        weightCol="class_weight",
        numTrees=40,
        maxDepth=7,
        seed=42
    )

    pipeline = Pipeline(
        stages=[
            assembler,
            rf
        ]
    )


    # ----------------------------------------------
    # MODEL TRAINING
    # ----------------------------------------------

    print("\nRandom Forest training started...")

    model = pipeline.fit(train)

    print("Random Forest training completed!")


    # ----------------------------------------------
    # VALIDATION
    # ----------------------------------------------

    predictions = model.transform(validation)

    evaluator = BinaryClassificationEvaluator(
        labelCol="Class",
        rawPredictionCol="rawPrediction",
        metricName="areaUnderPR"
    )

    pr_auc = evaluator.evaluate(predictions)

    print(
        "Validation PR-AUC:",
        round(pr_auc, 4)
    )


    # ----------------------------------------------
    # THRESHOLD OPTIMIZATION
    # ----------------------------------------------

    scored_rows = predictions.select(
        col("Class"),
        vector_to_array(
            col("probability")
        )[1].alias("fraud_score")
    ).collect()

    thresholds = [
        0.10,
        0.20,
        0.30,
        0.40,
        0.50,
        0.60,
        0.70,
        0.80,
        0.90
    ]

    results = []

    print("\nTHRESHOLD EVALUATION")

    for threshold in thresholds:

        precision, recall, f1, tp, fp, fn, tn = (
            calculate_metrics(
                scored_rows,
                threshold
            )
        )

        results.append({
            "threshold": threshold,
            "precision": precision,
            "recall": recall,
            "f1": f1,
            "tp": tp,
            "fp": fp,
            "fn": fn,
            "tn": tn
        })

        print(
            f"Threshold: {threshold:.2f} | "
            f"Precision: {precision:.4f} | "
            f"Recall: {recall:.4f} | "
            f"F1: {f1:.4f} | "
            f"TP: {tp} FP: {fp} "
            f"FN: {fn} TN: {tn}"
        )


    # ----------------------------------------------
    # SELECT BEST THRESHOLD
    # ----------------------------------------------

    best = max(
        results,
        key=lambda item: (
            item["f1"],
            item["precision"]
        )
    )


    # ----------------------------------------------
    # SAVE MODEL
    # ----------------------------------------------

    MODEL_PATH.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    print("\nSaving Random Forest model...")

    model.write().overwrite().save(
        str(MODEL_PATH)
    )


    # ----------------------------------------------
    # SAVE CONFIGURATION
    # ----------------------------------------------

    config = {
        "model_name": "Random Forest",
        "threshold": float(best["threshold"]),
        "validation_precision": float(best["precision"]),
        "validation_recall": float(best["recall"]),
        "validation_f1": float(best["f1"]),
        "validation_pr_auc": float(pr_auc),
        "features": features
    }

    with open(
        CONFIG_PATH,
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            config,
            file,
            indent=4
        )


    # ----------------------------------------------
    # FINAL RESULTS
    # ----------------------------------------------

    print("\nBEST VALIDATION RESULT")

    print("Threshold:", best["threshold"])

    print(
        "Precision:",
        round(best["precision"], 4)
    )

    print(
        "Recall:",
        round(best["recall"], 4)
    )

    print(
        "F1-score:",
        round(best["f1"], 4)
    )

    print(
        "PR-AUC:",
        round(pr_auc, 4)
    )

    print("\nModel saved:", MODEL_PATH)
    print("Config saved:", CONFIG_PATH)


finally:

    spark.stop()
