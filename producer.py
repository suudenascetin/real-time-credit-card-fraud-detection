
import argparse
import csv
import json
import random
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer


# ==================================================
# PROJECT CONFIGURATION
# ==================================================

PROJECT_DIR = Path(__file__).resolve().parent
CSV_PATH = PROJECT_DIR / "data" / "creditcard.csv"

KAFKA_TOPIC = "credit-card-transactions"
TEST_TIME_LIMIT = 151226.0


# ==================================================
# LOAD TEST DATA
# ==================================================

def load_test_data():

    normal_rows = []
    fraud_rows = []

    with CSV_PATH.open(
        "r",
        encoding="utf-8",
        newline=""
    ) as file:

        reader = csv.DictReader(file)

        for row in reader:

            if float(row["Time"]) <= TEST_TIME_LIMIT:
                continue

            if int(row["Class"]) == 1:
                fraud_rows.append(row)
            else:
                normal_rows.append(row)

    if not normal_rows:
        raise RuntimeError("No normal transactions found.")

    if not fraud_rows:
        raise RuntimeError("No fraud transactions found.")

    return normal_rows, fraud_rows


# ==================================================
# PREPARE TRANSACTIONS
# ==================================================

def prepare_transactions(
    normal_rows,
    fraud_rows,
    mode,
    count,
    fraud_every,
    seed
):

    rng = random.Random(seed)

    if mode == "natural":

        all_rows = normal_rows + fraud_rows

        if count > len(all_rows):
            raise ValueError(
                "Requested count exceeds available test records."
            )

        return rng.sample(all_rows, count)

    # Demo mode intentionally increases fraud frequency.

    fraud_count = max(1, count // fraud_every)
    normal_count = count - fraud_count

    if normal_count > len(normal_rows):
        raise ValueError("Not enough normal examples.")

    selected = (
        rng.sample(normal_rows, normal_count)
        + rng.choices(fraud_rows, k=fraud_count)
    )

    rng.shuffle(selected)

    return selected


# ==================================================
# BUILD KAFKA MESSAGE
# ==================================================

def build_message(row, transaction_id):

    message = {
        "transaction_id": transaction_id,
        "event_time": datetime.now(
            timezone.utc
        ).isoformat(),
        "Time": float(row["Time"]),
        "Amount": float(row["Amount"]),
    }

    for i in range(1, 29):
        message[f"V{i}"] = float(row[f"V{i}"])

    # Class is intentionally excluded.
    # The model must predict fraud independently.

    return message


# ==================================================
# MAIN PRODUCER
# ==================================================

def main():

    parser = argparse.ArgumentParser(
        description="Kafka credit card transaction producer"
    )

    parser.add_argument(
        "--mode",
        choices=["natural", "demo"],
        default="demo"
    )

    parser.add_argument(
        "--count",
        type=int,
        default=100
    )

    parser.add_argument(
        "--rate",
        type=float,
        default=2.0
    )

    parser.add_argument(
        "--fraud-every",
        type=int,
        default=10
    )

    parser.add_argument(
        "--seed",
        type=int,
        default=42
    )

    parser.add_argument(
        "--continuous",
        action="store_true"
    )

    args = parser.parse_args()

    if args.count <= 0:
        parser.error("--count must be positive")

    if args.rate <= 0:
        parser.error("--rate must be positive")

    if args.fraud_every <= 0:
        parser.error("--fraud-every must be positive")

    if not CSV_PATH.exists():
        raise FileNotFoundError(CSV_PATH)

    print("Loading held-out test transactions...")

    normal_rows, fraud_rows = load_test_data()

    print(f"Normal records: {len(normal_rows)}")
    print(f"Fraud records: {len(fraud_rows)}")
    print(f"Mode: {args.mode}")
    print(f"Base rate: {args.rate} transactions/second")

    if args.mode == "demo":

        print(
            "DEMO MODE: Fraud frequency is intentionally increased."
        )

    print(
        "VARIABLE TRAFFIC: Sending rate changes every 10 seconds."
    )

    # ==================================================
    # KAFKA CONNECTION
    # ==================================================

    producer = Producer({
        "bootstrap.servers": "127.0.0.1:9092",
        "broker.address.family": "v4",
        "client.id": "fraud-live-producer",
        "acks": "all",
    })

    delivered = 0
    failed = 0
    queued = 0

    transaction_id = int(time.time_ns() // 1000)

    # ==================================================
    # DELIVERY CALLBACK
    # ==================================================

    def delivery_report(err, msg):

        nonlocal delivered, failed

        if err is not None:

            failed += 1
            print(f"Delivery failed: {err}")

        else:

            delivered += 1

            print(
                f"Delivered | Partition={msg.partition()} "
                f"| Offset={msg.offset()}"
            )

    # ==================================================
    # TRANSACTION STREAMING
    # ==================================================

    cycle = 0

    stream_start = time.monotonic()
    next_send = stream_start

    # Separate random generator for traffic variation.
    # This does not affect transaction selection.
    speed_rng = random.Random(args.seed + 10000)

    rate_window = -1
    current_rate = args.rate

    try:

        while True:

            transactions = prepare_transactions(
                normal_rows,
                fraud_rows,
                args.mode,
                args.count,
                args.fraud_every,
                args.seed + cycle
            )

            # ------------------------------------------
            # VERIFY SELECTED TRANSACTIONS
            # ------------------------------------------

            actual_fraud = sum(
                int(row["Class"]) == 1
                for row in transactions
            )

            actual_normal = (
                len(transactions) - actual_fraud
            )

            print("\n--- SELECTED TRANSACTIONS ---")
            print("Normal:", actual_normal)
            print("Fraud:", actual_fraud)
            print("Total:", len(transactions))
            print("-----------------------------\n")

            cycle += 1

            print(
                f"\n--- BATCH {cycle} STARTED "
                f"({len(transactions)} transactions) ---"
            )

            # ------------------------------------------
            # SEND TRANSACTIONS TO KAFKA
            # ------------------------------------------

            for row in transactions:

                message = build_message(
                    row,
                    transaction_id
                )

                while True:

                    try:

                        producer.produce(
                            topic=KAFKA_TOPIC,
                            key=str(
                                transaction_id
                            ).encode("utf-8"),
                            value=json.dumps(
                                message
                            ).encode("utf-8"),
                            callback=delivery_report
                        )

                        break

                    except BufferError:

                        producer.poll(0.1)

                queued += 1

                print(
                    f"Queued: {queued} "
                    f"| ID={transaction_id} "
                    f"| Amount={message['Amount']:.2f}"
                )

                transaction_id += 1

                producer.poll(0)

                # ------------------------------------------
                # VARIABLE TRANSACTION RATE
                # ------------------------------------------

                elapsed = time.monotonic() - stream_start

                new_window = int(elapsed // 10)

                # Update traffic intensity every 10 seconds.
                if new_window != rate_window:

                    rate_window = new_window

                    rate_multiplier = speed_rng.uniform(
                        0.65,
                        1.35
                    )

                    current_rate = (
                        args.rate * rate_multiplier
                    )

                    print(
                        f"\nTraffic rate changed: "
                        f"{current_rate:.2f} "
                        f"transactions/second\n"
                    )

                # Schedule the next transaction according
                # to the current sending rate.

                next_send = (
                    max(next_send, time.monotonic())
                    + 1.0 / current_rate
                )

                time.sleep(
                    max(
                        0,
                        next_send - time.monotonic()
                    )
                )

            print(
                f"--- BATCH {cycle} FINISHED ---"
            )

            if not args.continuous:
                break

    except KeyboardInterrupt:

        print("\nProducer interrupted by user.")

    finally:

        print("\nWaiting for Kafka deliveries...")

        remaining = producer.flush(timeout=30)

        print("\n--- PRODUCER SUMMARY ---")
        print(f"Queued: {queued}")
        print(f"Delivered: {delivered}")
        print(f"Failed: {failed}")
        print(f"Pending: {remaining}")

        if remaining > 0 or failed > 0:

            raise RuntimeError(
                "Some Kafka messages were not delivered."
            )


if __name__ == "__main__":
    main()
