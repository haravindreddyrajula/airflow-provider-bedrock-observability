# Contributing

Bug reports, compatibility fixes and documentation improvements are welcome. Open an issue before
starting a large feature so the design can be agreed first.

## Development setup

```bash
python -m venv .venv
. .venv/bin/activate
pip install -e ".[dashboard]" pytest
pytest tests
```

The tests run entirely against `tests/mock_bedrock.py`, a local HTTP server that imitates the
Bedrock Runtime `InvokeModel` API and records every request in a ledger. No test may contact AWS,
and tests must not depend on `~/.aws` files or instance metadata.

## Pull requests

- Keep changes focused and add a test for every behaviour change.
- Run the full test suite before opening the pull request.
- Update `README.md` and `CHANGELOG.md` when behaviour or setup changes.
- Support both Airflow 2.11+ and Airflow 3.x. CI runs the suite on both.

## Design rules

- Count what went on the wire. `http_attempts` comes from botocore events, not only from this
  hook's retry loop.
- Unknown is not zero. Missing usage or pricing is stored as `NULL`, never as a free call.
- Throttling is a fact about any attempt, separate from the terminal `status`.
- Do not store prompt text by default. `store_request_preview` is opt-in and truncated.
- Do not rename or reorder the columns of `bedrock_task_metrics_v2` without a migration plan.

## Releasing

1. Update the version in `pyproject.toml`, `bedrock_observability/__init__.py`,
   `bedrock_observability/get_provider_info.py` and `CHANGELOG.md`.
2. Build and check locally: `uv build` then `uvx --from twine twine check dist/*`.
3. Commit, tag `vX.Y.Z`, push the tag and publish a GitHub release for it.
4. The `Publish to PyPI` workflow builds the distribution and uploads it through PyPI Trusted
   Publishing. Never commit a PyPI token or other credential.
