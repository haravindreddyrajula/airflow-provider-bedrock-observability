"""
Streamlit dashboard for cost/latency/throttling trends across DAGs & models.

Run with:  streamlit run bedrock_observability/dashboard.py -- --conn-id bedrock_obs_db
(Everything after `--` is passed through as CLI args to this script.)
"""
from __future__ import annotations
import argparse
import sys

import pandas as pd
import plotly.express as px
import streamlit as st

from bedrock_observability.db import MetricsStore

st.set_page_config(page_title="Bedrock Observability", layout="wide")


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--conn-id", default="bedrock_obs_db")
    parser.add_argument("--sqlite-path", default=None,
                         help="Bypass Airflow connections, point straight at a sqlite file for local dev.")
    args, _ = parser.parse_known_args(sys.argv[1:])
    return args


@st.cache_data(ttl=60)
def load_data(conn_id: str, sqlite_path: str | None, since_days: int) -> pd.DataFrame:
    if sqlite_path:
        store = MetricsStore(f"sqlite:///{sqlite_path}")
    else:
        store = MetricsStore.from_airflow_connection(conn_id)
    return store.to_dataframe(since_days=since_days)


def main():
    args = parse_args()

    st.title("🪨 Bedrock Cost & Latency Observability")
    st.caption("Per-DAG, per-model spend, latency and throttling for Bedrock calls made inside Airflow tasks.")

    with st.sidebar:
        since_days = st.slider("Lookback window (days)", 1, 90, 14)
        st.button("Refresh now", on_click=lambda: st.cache_data.clear())

    df = load_data(args.conn_id, args.sqlite_path, since_days)

    if df.empty:
        st.info("No metrics recorded yet. Run a DAG using BedrockInvokeObservedOperator "
                "or @observe_bedrock_call, then refresh.")
        return

    df["date"] = df["created_at"].dt.date

    total_cost = df["cost_usd"].sum(skipna=True)
    total_calls = len(df)
    throttle_rate = (df["was_throttled"].sum() / total_calls * 100) if total_calls else 0
    avg_latency = df["latency_ms"].mean()

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total spend", f"${total_cost:,.2f}")
    c2.metric("Total calls", f"{total_calls:,}")
    c3.metric("Throttle rate", f"{throttle_rate:.1f}%")
    c4.metric("Avg latency", f"{avg_latency:,.0f} ms")

    st.subheader("Daily cost by DAG")
    cost_by_dag = df.groupby(["date", "dag_id"], as_index=False)["cost_usd"].sum()
    st.plotly_chart(
        px.bar(cost_by_dag, x="date", y="cost_usd", color="dag_id", barmode="stack"),
        use_container_width=True,
    )

    left, right = st.columns(2)
    with left:
        st.subheader("Cost by model")
        cost_by_model = df.groupby("model_id", as_index=False)["cost_usd"].sum().sort_values("cost_usd", ascending=False)
        st.plotly_chart(px.pie(cost_by_model, names="model_id", values="cost_usd"), use_container_width=True)

    with right:
        st.subheader("p50 / p95 latency by model")
        lat = df.groupby("model_id")["latency_ms"].agg(p50="median", p95=lambda s: s.quantile(0.95)).reset_index()
        st.plotly_chart(px.bar(lat, x="model_id", y=["p50", "p95"], barmode="group"), use_container_width=True)

    st.subheader("Throttling & errors over time")
    status_counts = df.groupby(["date", "status"], as_index=False).size()
    st.plotly_chart(
        px.area(status_counts, x="date", y="size", color="status"),
        use_container_width=True,
    )

    st.subheader("Slowest / most expensive individual task runs")
    top = df.sort_values("cost_usd", ascending=False).head(20)[
        ["created_at", "dag_id", "task_id", "model_id", "total_tokens", "latency_ms", "cost_usd", "status"]
    ]
    st.dataframe(top, use_container_width=True)


if __name__ == "__main__":
    main()
