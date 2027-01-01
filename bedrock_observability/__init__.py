"""Bedrock observability provider for Apache Airflow."""
from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("airflow-provider-bedrock-observability")
except PackageNotFoundError:  # running from a source checkout without installation
    __version__ = "0.2.0"

__all__ = ["__version__"]
