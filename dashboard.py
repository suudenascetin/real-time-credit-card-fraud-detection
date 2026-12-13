
import subprocess
import sys
from pathlib import Path

import pandas as pd
import psycopg2
import streamlit as st


# ==================================================
# PAGE CONFIGURATION
# ==================================================

PROJECT_DIR = Path(__file__).resolve().parent

st.set_page_config(
    page_title="Real-Time Fraud Detection",
    page_icon="🛡️",
    layout="wide",
    initial_sidebar_state="collapsed",
)


# ==================================================
# DATABASE CONFIGURATION
# ==================================================

DB_CONFIG = {
    "host": "127.0.0.1",
    "port": 5432,
    "dbname": "fraud_detection",
    "user": "postgres",
    "connect_timeout": 5,
}


def get_connection():

    password = st.session_state.get("db_password", "")

    if not password:
        raise RuntimeError(
            "PostgreSQL password is not configured."
        )

    return psycopg2.connect(
        **DB_CONFIG,
        password=password
    )


# ==================================================
# CUSTOM CSS
# ==================================================

st.markdown(
    """
    <style>
    .block-container {
        padding-top: 1.5rem;
        padding-bottom: 2rem;
        max-width: 1500px;
    }

    div[data-testid="stMetric"] {
        background-color: rgba(128, 128, 128, 0.07);
        border: 1px solid rgba(128, 128, 128, 0.18);
        padding: 16px;
        border-radius: 12px;
    }

    div[data-testid="stMetricLabel"] {
        font-size: 14px;
    }

    div[data-testid="stMetricValue"] {
        font-size: 28px;
        font-weight: 650;
    }

    .section-title {
        font-size: 19px;
        font-weight: 650;
        margin-bottom: 8px;
    }
    </style>
    """,
    unsafe_allow_html=True,
)


# ==================================================
# SESSION STATE
# ==================================================

defaults = {
    "producer_process": None,
    "simulation_status": "Idle",
    "auto_refresh": True,
    "db_password": "",
}

for key, value in defaults.items():

    if key not in st.session_state:
        st.session_state[key] = value


# ==================================================
# POSTGRESQL PASSWORD DIALOG
# ==================================================

@st.dialog(
    "PostgreSQL Connection",
    dismissible=False
)
def password_dialog():

    st.write(
        "Enter your PostgreSQL password to connect "
        "to the fraud detection database."
    )

    with st.form("database_login"):

        password = st.text_input(
            "PostgreSQL Password",
            type="password",
            placeholder="Enter your password"
        )

        submitted = st.form_submit_button(
            "Connect",
            type="primary",
            use_container_width=True
        )

        if submitted:

            if not password:
                st.error(
                    "Please enter your PostgreSQL password."
                )
                return

            try:

                connection = psycopg2.connect(
                    **DB_CONFIG,
                    password=password
                )

                connection.close()

                st.session_state.db_password = password

                st.rerun()

            except psycopg2.Error:

                st.error(
                    "Could not connect to PostgreSQL. "
                    "Please check your password "
                    "and database connection."
                )


if not st.session_state.db_password:

    password_dialog()

    st.stop()


# ==================================================
# HEADER
# ==================================================

st.title(" Real-Time Credit Card Fraud Detection")

st.caption(
    "Apache Kafka  |  Spark Structured Streaming  |  "
    "Random Forest  |  PostgreSQL"
)


# ==================================================
# TRANSACTION SIMULATION
# ==================================================

st.subheader("Transaction Simulation")

process = st.session_state.producer_process

if process is not None and process.poll() is not None:

    return_code = process.returncode

    st.session_state.producer_process = None

    if st.session_state.simulation_status == "Running":

        st.session_state.simulation_status = (
            "Completed"
            if return_code == 0
            else "Failed"
        )


start_col, stop_col, status_col = st.columns([1, 1, 2])


# ==================================================
# START SIMULATION
# ==================================================

with start_col:

    if st.button(
        "▶ Start Simulation",
        type="primary",
        disabled=(
            st.session_state.producer_process is not None
        ),
        use_container_width=True,
    ):

        producer_path = PROJECT_DIR / "producer.py"

        command = [
            sys.executable,
            str(producer_path),
            "--mode", "demo",
            "--count", "10000",
            "--rate", "20",
            "--fraud-every", "10",
        ]

        try:

            creationflags = getattr(
                subprocess,
                "CREATE_NO_WINDOW",
                0,
            )

            process = subprocess.Popen(
                command,
                cwd=str(PROJECT_DIR),
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                creationflags=creationflags,
            )

            st.session_state.producer_process = process

            st.session_state.simulation_status = "Running"

            st.rerun()

        except Exception as error:

            st.error(
                f"Could not start simulation: {error}"
            )


# ==================================================
# STOP SIMULATION
# ==================================================

with stop_col:

    if st.button(
        "■ Stop Simulation",
        disabled=(
            st.session_state.producer_process is None
        ),
        use_container_width=True,
    ):

        process = st.session_state.producer_process

        if process is not None and process.poll() is None:

            process.terminate()

            try:

                process.wait(timeout=5)

            except subprocess.TimeoutExpired:

                process.kill()

                process.wait(timeout=5)

        st.session_state.producer_process = None

        st.session_state.simulation_status = "Stopped"

        st.rerun()


# ==================================================
# SIMULATION STATUS
# ==================================================

with status_col:

    status = st.session_state.simulation_status

    if status == "Running":

        st.success("Simulation is running")

    elif status == "Completed":

        st.info("Simulation completed")

    elif status == "Failed":

        st.error(
            "Simulation process exited with an error"
        )

    elif status == "Stopped":

        st.warning("Simulation stopped")

    else:

        st.info("Simulation is idle")


st.caption(
    "Demo mode intentionally oversamples fraud examples "
    "to demonstrate the detection pipeline. "
    "This is not the natural fraud prevalence."
)

st.divider()


# ==================================================
# AUTO REFRESH
# ==================================================

refresh_col, manual_col = st.columns([2, 1])

with refresh_col:

    st.toggle(
        "Live Dashboard (10-second refresh)",
        key="auto_refresh",
    )

with manual_col:

    if st.button(
        "↻ Refresh Now",
        use_container_width=True,
    ):

        st.rerun()


# ==================================================
# LOAD DATABASE DATA
# ==================================================

def load_predictions():

    query = """
        SELECT
            transaction_id,
            event_time,
            amount,
            fraud_score,
            fraud_prediction,
            status,
            kafka_partition,
            kafka_offset,
            processed_at
        FROM fraud_predictions
        ORDER BY processed_at DESC, id DESC
    """

    with get_connection() as conn:

        with conn.cursor() as cursor:

            cursor.execute(query)

            records = cursor.fetchall()

            columns = [
                description[0]
                for description in cursor.description
            ]

    return pd.DataFrame(
        records,
        columns=columns,
    )


# ==================================================
# DASHBOARD
# ==================================================

def dashboard():

    try:

        df = load_predictions()

    except Exception as error:

        st.error(
            f"Could not load PostgreSQL data: {error}"
        )

        return

    if df.empty:

        st.info(
            "No transactions recorded yet. "
            "Start the simulation to generate transactions."
        )

        return


    # ==================================================
    # DATA PREPARATION
    # ==================================================

    df["amount"] = pd.to_numeric(
        df["amount"],
        errors="coerce",
    )

    df["fraud_score"] = pd.to_numeric(
        df["fraud_score"],
        errors="coerce",
    )

    df["fraud_prediction"] = pd.to_numeric(
        df["fraud_prediction"],
        errors="coerce",
    )

    df["processed_at"] = pd.to_datetime(
        df["processed_at"],
        utc=True,
        errors="coerce",
    )

    total = len(df)

    fraud_df = df[
        df["fraud_prediction"] == 1
    ].copy()

    fraud_count = len(fraud_df)

    normal_count = total - fraud_count

    fraud_rate = (
        fraud_count / total * 100
        if total > 0
        else 0
    )


    # ==================================================
    # KPI CARDS
    # ==================================================

    st.subheader("Transaction Overview")

    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Total Transactions",
        f"{total:,}",
    )

    c2.metric(
        "Normal Transactions",
        f"{normal_count:,}",
    )

    c3.metric(
        "Fraud Alerts",
        f"{fraud_count:,}",
    )

    c4.metric(
        "Fraud Rate",
        f"{fraud_rate:.2f}%",
    )

    st.divider()


    # ==================================================
    # LATEST FRAUD ALERT
    # ==================================================

    st.subheader("Latest Fraud Alert")

    if fraud_df.empty:

        st.success(
            "No fraud alerts detected in stored records."
        )

    else:

        latest = fraud_df.iloc[0]

        st.error(
            f"FRAUD DETECTED — "
            f"Transaction #{latest['transaction_id']}"
        )

        a1, a2, a3 = st.columns(3)

        a1.metric(
            "Transaction ID",
            str(latest["transaction_id"]),
        )

        a2.metric(
            "Transaction Amount",
            (
                f"{latest['amount']:,.2f}"
                if pd.notna(latest["amount"])
                else "N/A"
            ),
        )

        a3.metric(
            "Fraud Score",
            (
                f"{latest['fraud_score']:.4f}"
                if pd.notna(latest["fraud_score"])
                else "N/A"
            ),
        )

        st.caption(
            f"Processed at: {latest['processed_at']}"
        )

    st.divider()


    # ==================================================
    # DISTRIBUTION CHARTS
    # ==================================================

    left, right = st.columns(2)

    with left:

        st.subheader("Transaction Distribution")

        distribution = pd.DataFrame({
            "Status": ["NORMAL", "FRAUD"],
            "Count": [normal_count, fraud_count],
        })

        st.bar_chart(
            distribution,
            x="Status",
            y="Count",
        )


    with right:

        st.subheader("Fraud Score Distribution")

        labels = [
            "0.0 - 0.2",
            "0.2 - 0.4",
            "0.4 - 0.6",
            "0.6 - 0.8",
            "0.8 - 1.0",
        ]

        score_bins = pd.cut(
            df["fraud_score"].dropna(),
            bins=[
                0,
                0.2,
                0.4,
                0.6,
                0.8,
                1.0000001,
            ],
            labels=labels,
            include_lowest=True,
        )

        score_counts = (
            score_bins
            .value_counts(sort=False)
            .reindex(labels, fill_value=0)
        )

        score_chart = pd.DataFrame({
            "Score Range": labels,
            "Transaction Count": score_counts.to_numpy(),
        })

        st.bar_chart(
            score_chart,
            x="Score Range",
            y="Transaction Count",
        )

    st.divider()


    # ==================================================
    # TRANSACTION ACTIVITY - 10 SECOND WINDOWS
    # ==================================================

    st.subheader("Transaction Activity Over Time")

    st.caption(
        "Transaction activity from the first recorded event "
        "to the latest recorded event "
        "(10-second windows, UTC)."
    )

    activity = df[
        ["event_time", "fraud_prediction"]
    ].copy()

    activity["event_time"] = pd.to_datetime(
        activity["event_time"],
        utc=True,
        errors="coerce",
    )

    activity["fraud_prediction"] = pd.to_numeric(
        activity["fraud_prediction"],
        errors="coerce",
    )

    activity = activity.dropna(
        subset=[
            "event_time",
            "fraud_prediction",
        ]
    )

    if activity.empty:

        st.info(
            "No transaction timestamps are available "
            "for the activity chart."
        )

    else:

        activity["Fraud Alerts"] = (
            activity["fraud_prediction"] == 1
        ).astype(int)

        activity["time_window"] = (
            activity["event_time"].dt.floor("10s")
        )

        chart_start = activity["time_window"].min()

        chart_end = activity["time_window"].max()

        full_windows = pd.date_range(
            start=chart_start,
            end=chart_end,
            freq="10s",
        )

        activity_chart = (
            activity
            .groupby("time_window")
            .agg(
                **{
                    "Total Transactions": (
                        "fraud_prediction",
                        "size",
                    ),
                    "Fraud Alerts": (
                        "Fraud Alerts",
                        "sum",
                    ),
                }
            )
            .reindex(
                full_windows,
                fill_value=0,
            )
        )

        activity_chart.index.name = (
            "Transaction Time (UTC)"
        )

        activity_chart = activity_chart.reset_index()

        st.line_chart(
            activity_chart,
            x="Transaction Time (UTC)",
            y=[
                "Total Transactions",
                "Fraud Alerts",
            ],
            x_label="Transaction Time (UTC)",
            y_label="Number of Transactions",
            height=400,
        )

    st.divider()


    # ==================================================
    # RECENT TRANSACTIONS
    # ==================================================

    st.subheader("Recent Transactions")

    status_filter = st.selectbox(
        "Filter by status",
        ["ALL", "NORMAL", "FRAUD"],
        key="status_filter",
    )

    if status_filter == "ALL":

        filtered = df.copy()

    else:

        filtered = df[
            df["status"] == status_filter
        ].copy()

    recent = filtered.head(50).copy()

    recent["fraud_score"] = (
        recent["fraud_score"].round(4)
    )

    st.caption(
        f"Showing {len(recent)} latest transactions."
    )

    st.dataframe(
        recent,
        width="stretch",
        hide_index=True,
        height=350,
    )

    st.divider()


    # ==================================================
    # FRAUD ALERT TABLE
    # ==================================================

    st.subheader("Fraud Alerts")

    if fraud_df.empty:

        st.success("No fraud alerts.")

    else:

        alerts = fraud_df[
            [
                "transaction_id",
                "amount",
                "fraud_score",
                "event_time",
            ]
        ].head(50).copy()

        alerts["fraud_score"] = (
            alerts["fraud_score"].round(4)
        )

        st.error(
            f"{fraud_count} transactions flagged as fraud."
        )

        st.dataframe(
            alerts,
            width="stretch",
            hide_index=True,
            height=300,
        )

    st.divider()

    st.caption(
        "Data source: PostgreSQL fraud_predictions table."
    )


# ==================================================
# RUN DASHBOARD
# ==================================================

refresh_interval = (
    "10s"
    if st.session_state.auto_refresh
    else None
)

st.fragment(
    run_every=refresh_interval
)(dashboard)()
