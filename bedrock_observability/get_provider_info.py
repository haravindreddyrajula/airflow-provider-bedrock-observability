"""Provider manifest read by Airflow's ProvidersManager through the
``apache_airflow_provider`` entry point declared in pyproject.toml.
"""


def get_provider_info():
    return {
        "package-name": "airflow-provider-bedrock-observability",
        "name": "Bedrock Observability",
        "description": (
            "Request-level cost, retry, throttling and latency observability for "
            "Amazon Bedrock InvokeModel calls made inside Airflow tasks."
        ),
        "versions": ["0.2.0"],
    }
