
import os
import sys
import getpass
import shutil
import subprocess
from pathlib import Path

import pyspark


PROJECT_DIR = Path(__file__).resolve().parent

# Request PostgreSQL password securely.
password = getpass.getpass("PostgreSQL password: ")

# Prepare Spark environment.
env = os.environ.copy()

env["FRAUD_DB_PASSWORD"] = password
env["PYSPARK_PYTHON"] = sys.executable
env["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Locate PySpark installation.
spark_home = Path(pyspark.__file__).resolve().parent

env["SPARK_HOME"] = str(spark_home)
env["SPARK_LOCAL_IP"] = "127.0.0.1"

# Configure Hadoop if winutils is installed.
hadoop_home = Path("C:/hadoop-3.4.1")

if (hadoop_home / "bin" / "winutils.exe").exists():
    env["HADOOP_HOME"] = str(hadoop_home)
    env["PATH"] = (
        str(hadoop_home / "bin")
        + os.pathsep
        + env.get("PATH", "")
    )

# Locate Spark Submit.
spark_submit = shutil.which("spark-submit.cmd")

if not spark_submit:
    candidate = spark_home / "bin" / "spark-submit.cmd"

    if candidate.exists():
        spark_submit = str(candidate)
    else:
        raise FileNotFoundError(
            "spark-submit.cmd not found. "
            "Check your Spark installation."
        )

print("Project:", PROJECT_DIR)
print("Spark Home:", spark_home)
print("Spark Submit:", spark_submit)

# Launch Spark Structured Streaming.
command = [
    spark_submit,
    "--packages",
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1",
    str(PROJECT_DIR / "stream_consumer.py"),
]

print("\nStarting Fraud Detection Streaming...")

try:
    result = subprocess.run(
        command,
        env=env,
        cwd=str(PROJECT_DIR)
    )

    sys.exit(result.returncode)

except KeyboardInterrupt:
    print("\nStreaming interrupted by user.")
    sys.exit(0)
