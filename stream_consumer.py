
import os
import sys
import json
from pathlib import Path

import psycopg2
from psycopg2.extras import execute_values

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, when
from pyspark.sql.types import (
    StructType,
    StructField,
    LongType,
    DoubleType,
    StringType
)
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array


# ==================================================
# PROJECT CONFIGURATION
# ==================================================

PROJECT_DIR = Path(__file__).resolve().parent

MODEL_PATH = PROJECT_DIR / "models" / "random_forest"
CONFIG_PATH = PROJECT_DIR / "models" / "rf_config.json"

CHECKPOINT_PATH = (
    PROJECT_DIR / "checkpoints" / "fraud_postgres_v1"
)

KAFKA_TOPIC = "credit-card-transactions"


# ==================================================
# DATABASE CONFIGURATION
# ==================================================

db_password = os.environ.get("FRAUD_DB_PASSWORD")

if not db_password:
    raise RuntimeError(
        "FRAUD_DB_PASSWORD environment variable is missing."
    )

DB_CONFIG = {
    "host": "127.0.0.1",
    "port": 5432,
    "dbname": "fraud_detection",
    "user": "postgres",
    "password": db_password,
    "connect_timeout": 10,
}


# ==================================================
# SPARK SESSION
# ==================================================

spark = (
    SparkSession.builder
    .appName("FraudDetectionPostgreSQL")
    .master("local[2]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


# ==================================================
# SAVE PREDICTIONS TO POSTGRESQL
# ==================================================

def save_batch_to_postgres(batch_df, batch_id):

    connection = None
    inserted = 0
    sample_predictions = []
    processed = 0
    batch_fraud_count = 0

    try:

        connection = psycopg2.connect(**DB_CONFIG)

        insert_sql = """
            INSERT INTO fraud_predictions (
                transaction_id,
                event_time,
                amount,
                fraud_score,
                fraud_prediction,
                status,
                kafka_topic,
                kafka_partition,
                kafka_offset
            )
            VALUES %s
            ON CONFLICT (
                kafka_topic,
                kafka_partition,
                kafka_offset
            ) DO NOTHING
            RETURNING id
        """

        with connection.cursor() as cursor:

            records = []

            for row in batch_df.toLocalIterator():

                transaction_id = int(row["transaction_id"])
                amount = float(row["Amount"])
                fraud_score = float(row["fraud_score"])
                fraud_prediction = int(row["fraud_prediction"])
                status = row["status"]

                processed += 1
                batch_fraud_count += fraud_prediction

                # Keep the first five predictions for terminal output.
                if len(sample_predictions) < 5:

                    sample_predictions.append((
                        transaction_id,
                        amount,
                        fraud_score,
                        fraud_prediction,
                        status,
                    ))

                # Preserve the existing PostgreSQL write logic.
                records.append((
                    transaction_id,
                    row["event_time"],
                    amount,
                    fraud_score,
                    fraud_prediction,
                    status,
                    row["kafka_topic"],
                    int(row["kafka_partition"]),
                    int(row["kafka_offset"]),
                ))

                if len(records) >= 1000:

                    execute_values(
                        cursor,
                        insert_sql,
                        records,
                        page_size=1000
                    )

                    inserted += len(cursor.fetchall())
                    records.clear()

            if records:

                execute_values(
                    cursor,
                    insert_sql,
                    records,
                    page_size=1000
                )

                inserted += len(cursor.fetchall())

        connection.commit()

        # ==================================================
        # DISPLAY REAL MICRO-BATCH PREDICTIONS
        # ==================================================

        if processed > 0:

            print("\n" + "=" * 85, flush=True)
            print(
                f"SPARK MICRO-BATCH {batch_id} "
                f"- FRAUD DETECTION RESULTS",
                flush=True
            )
            print("=" * 85, flush=True)

            print(
                f"{'Transaction ID':<20}"
                f"{'Amount':>12}"
                f"{'Fraud Score':>15}"
                f"{'Prediction':>15}"
                f"{'Status':>12}",
                flush=True
            )

            print("-" * 85, flush=True)

            for (
                transaction_id,
                amount,
                fraud_score,
                fraud_prediction,
                status
            ) in sample_predictions:

                print(
                    f"{transaction_id:<20}"
                    f"{amount:>12.2f}"
                    f"{fraud_score:>15.4f}"
                    f"{fraud_prediction:>15}"
                    f"{status:>12}",
                    flush=True
                )

            print("-" * 85, flush=True)
            print(
                f"Records processed in batch: {processed}",
                flush=True
            )
            print(
                f"Fraud predictions in batch: {batch_fraud_count}",
                flush=True
            )
            print(
                f"New records inserted into PostgreSQL: {inserted}",
                flush=True
            )
            print("=" * 85 + "\n", flush=True)

        else:

            print(
                f"Batch {batch_id}: "
                "No transactions to process.",
                flush=True
            )

    except Exception:

        if connection is not None:
            connection.rollback()

        raise

    finally:

        if connection is not None:
            connection.close()


# ==================================================
# MAIN STREAMING PIPELINE
# ==================================================

try:

    # 1. Load trained Random Forest model.

    if not MODEL_PATH.exists():
        raise FileNotFoundError(
            f"Model not found: {MODEL_PATH}"
        )

    if not CONFIG_PATH.exists():
        raise FileNotFoundError(
            f"Config not found: {CONFIG_PATH}"
        )

    model = PipelineModel.load(str(MODEL_PATH))

    with open(
        CONFIG_PATH,
        "r",
        encoding="utf-8"
    ) as file:

        config = json.load(file)

    threshold = float(config["threshold"])

    if not 0 <= threshold <= 1:
        raise ValueError("Invalid fraud threshold.")

    print("Random Forest model loaded.", flush=True)
    print("Threshold:", threshold, flush=True)


    # 2. Define incoming Kafka JSON schema.

    fields = [
        StructField("transaction_id", LongType(), True),
        StructField("event_time", StringType(), True),
        StructField("Time", DoubleType(), True),
        StructField("Amount", DoubleType(), True),
    ]

    for i in range(1, 29):

        fields.append(
            StructField(f"V{i}", DoubleType(), True)
        )

    schema = StructType(fields)


    # 3. Read Kafka stream.

    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            "127.0.0.1:9092"
        )
        .option(
            "subscribe",
            KAFKA_TOPIC
        )
        .option(
            "startingOffsets",
            "earliest"
        )
        .load()
    )


    # 4. Parse JSON and retain Kafka metadata.

    transactions = (
        kafka_stream
        .select(
            from_json(
                col("value").cast("string"),
                schema
            ).alias("transaction"),

            col("topic").alias("kafka_topic"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset")
        )
        .select(
            "transaction.*",
            "kafka_topic",
            "kafka_partition",
            "kafka_offset"
        )
    )


    # 5. Remove invalid records.

    required_fields = (
        ["transaction_id", "event_time", "Time", "Amount"]
        + [f"V{i}" for i in range(1, 29)]
    )

    transactions = transactions.dropna(
        subset=required_fields
    )


    # 6. Apply Random Forest model.

    predictions = model.transform(transactions)


    # 7. Calculate fraud score and classification.

    predictions = (
        predictions

        .withColumn(
            "fraud_score",
            vector_to_array(
                col("probability")
            )[1]
        )

        .withColumn(
            "fraud_prediction",
            when(
                col("fraud_score") >= threshold,
                1
            ).otherwise(0)
        )

        .withColumn(
            "status",
            when(
                col("fraud_prediction") == 1,
                "FRAUD"
            ).otherwise("NORMAL")
        )
    )


    # 8. Select PostgreSQL output columns.

    output = predictions.select(
        "transaction_id",
        "event_time",
        "Amount",
        "fraud_score",
        "fraud_prediction",
        "status",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset"
    )


    # 9. Start streaming query.

    print(
        "Starting Kafka to PostgreSQL streaming...",
        flush=True
    )

    CHECKPOINT_PATH.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    query = (
        output.writeStream

        .foreachBatch(
            save_batch_to_postgres
        )

        .option(
            "checkpointLocation",
            str(CHECKPOINT_PATH)
        )

        .trigger(
            processingTime="3 seconds"
        )

        .start()
    )

    print(
        "Streaming started successfully.",
        flush=True
    )

    query.awaitTermination()


finally:

    spark.stop()
