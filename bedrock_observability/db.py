"""
Storage layer for observability records.

Metrics are stored through the Airflow connection named `bedrock_obs_db`
(for example `AIRFLOW_CONN_BEDROCK_OBS_DB`). Point it at the database
Airflow already uses, and the provider creates one extra table there. If
the connection cannot be resolved, writes fall back to the local SQLite
file `bedrock_observability.db` so local development and tests keep working.
"""
from __future__ import annotations
import datetime as dt
import json
import logging
from dataclasses import dataclass, field, asdict
from typing import Optional

from sqlalchemy import (
    create_engine, Column, String, Float, Integer, DateTime, Text, Boolean
)
from sqlalchemy.orm import declarative_base, sessionmaker

logger = logging.getLogger(__name__)
Base = declarative_base()

TABLE_NAME = "bedrock_task_metrics_v2"


class BedrockTaskMetric(Base):
    __tablename__ = TABLE_NAME

    id = Column(Integer, primary_key=True, autoincrement=True)
    dag_id = Column(String(250), index=True, nullable=False)
    task_id = Column(String(250), index=True, nullable=False)
    run_id = Column(String(250), index=True, nullable=True)
    try_number = Column(Integer, nullable=True)
    map_index = Column(Integer, default=-1)
    model_id = Column(String(150), index=True, nullable=False)
    region = Column(String(50), nullable=True)
    input_tokens = Column(Integer, nullable=True)
    output_tokens = Column(Integer, nullable=True)
    cache_read_tokens = Column(Integer, nullable=True)
    cache_write_tokens = Column(Integer, nullable=True)
    total_tokens = Column(Integer, nullable=True)
    latency_ms = Column(Float, nullable=False)  # wall clock, includes waiting between attempts
    in_flight_ms = Column(Float, nullable=True)  # sum over HTTP requests
    cost_usd = Column(Float, nullable=True)
    was_throttled = Column(Boolean, default=False)
    throttled_attempts = Column(Integer, default=0)
    http_attempts = Column(Integer, default=0)  # requests on the wire, all layers
    hook_attempts = Column(Integer, default=0)  # SDK calls issued by the hook
    retry_count = Column(Integer, default=0)  # http_attempts - 1
    status = Column(String(20), nullable=False)  # success | error | throttled
    error_message = Column(Text, nullable=True)
    attempts_json = Column(Text, nullable=True)
    request_preview = Column(Text, nullable=True)
    created_at = Column(DateTime, default=dt.datetime.utcnow, index=True)


@dataclass
class MetricRecord:
    dag_id: str
    task_id: str
    model_id: str
    latency_ms: float
    status: str
    run_id: Optional[str] = None
    try_number: Optional[int] = None
    region: Optional[str] = None
    input_tokens: Optional[int] = None
    output_tokens: Optional[int] = None
    total_tokens: Optional[int] = None
    map_index: int = -1
    cache_read_tokens: Optional[int] = None
    cache_write_tokens: Optional[int] = None
    in_flight_ms: Optional[float] = None
    throttled_attempts: int = 0
    http_attempts: int = 0
    hook_attempts: int = 0
    attempts_json: Optional[str] = None
    cost_usd: Optional[float] = None
    was_throttled: bool = False
    retry_count: int = 0
    error_message: Optional[str] = None
    request_preview: Optional[str] = None


class MetricsStore:
    """Thin wrapper so both the operator/decorator and the Streamlit
    dashboard share one code path for reading/writing metrics."""

    def __init__(self, connection_string: str):
        self.engine = create_engine(connection_string, pool_pre_ping=True)
        self.Session = sessionmaker(bind=self.engine)
        Base.metadata.create_all(self.engine)

    @classmethod
    def from_airflow_connection(cls, conn_id: str = "bedrock_obs_db") -> "MetricsStore":
        """Resolve a SQLAlchemy URI from an Airflow Connection so credentials
        stay in Airflow's Connections UI/Secrets backend, not in code."""
        try:
            from airflow.hooks.base import BaseHook
            conn = BaseHook.get_connection(conn_id)
            uri = conn.get_uri().replace("postgres://", "postgresql://", 1)
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "Could not resolve Airflow connection '%s' (%s); falling back "
                "to local sqlite file for dev/testing.", conn_id, exc
            )
            uri = "sqlite:///bedrock_observability.db"
        return cls(uri)

    def write(self, record: MetricRecord) -> None:
        session = self.Session()
        try:
            session.add(BedrockTaskMetric(**asdict(record)))
            session.commit()
        except Exception:
            session.rollback()
            logger.exception("Failed to persist Bedrock observability metric")
        finally:
            session.close()

    def to_dataframe(self, since_days: int = 30):
        import pandas as pd
        cutoff = dt.datetime.utcnow() - dt.timedelta(days=since_days)
        query = f"SELECT * FROM {TABLE_NAME} WHERE created_at >= '{cutoff.isoformat()}'"
        return pd.read_sql(query, self.engine, parse_dates=["created_at"])
