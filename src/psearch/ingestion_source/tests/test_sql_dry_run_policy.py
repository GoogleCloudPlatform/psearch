#
# Copyright 2025 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Unit and HTTP integration tests for ingestion_source /dry-run-query policy."""

from typing import Any
from unittest.mock import MagicMock

from fastapi.testclient import TestClient
from google.api_core.exceptions import Forbidden
import pytest

try:
    from psearch.ingestion_source import main as ingestion_main
    from psearch.ingestion_source.sql_dry_run_policy import (
        MAX_DRY_RUN_SQL_CHARS,
        SQLDryRunConfigError,
        SQLDryRunPolicyError,
        SQLDryRunSyntaxError,
        validate_dry_run_sql,
    )
except ModuleNotFoundError:
    from ingestion_source import main as ingestion_main
    from ingestion_source.sql_dry_run_policy import (
        MAX_DRY_RUN_SQL_CHARS,
        SQLDryRunConfigError,
        SQLDryRunPolicyError,
        SQLDryRunSyntaxError,
        validate_dry_run_sql,
    )


def _clear_auth_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in (
        "INGESTION_ADMIN_TOKEN",
        "ADMIN_TOKEN",
        "INGESTION_AUTH_AUDIENCE",
        "INGESTION_ALLOWED_PRINCIPALS",
        "INGESTION_ALLOWED_DOMAINS",
        "INGESTION_ALLOWED_DATASETS",
        "ALLOWED_ORIGINS",
    ):
        monkeypatch.delenv(var, raising=False)


@pytest.mark.parametrize(
    "sql_script",
    [
        "SELECT * FROM `other-proj.psearch_raw.catalog`",
        "SELECT * FROM `bigquery-public-data.samples.shakespeare`",
        "SELECT * FROM other-proj-123.psearch_raw.catalog",
        "SELECT * FROM `other-proj:psearch_raw.catalog`",
        "SELECT * FROM secret_ds.users",
        "SELECT * FROM `proj.hr_salaries.employees`",
        "SELECT * FROM psearch_raw.INFORMATION_SCHEMA.TABLES",
        "SELECT * FROM `region-us`.INFORMATION_SCHEMA.SCHEMATA",
        "SELECT * FROM psearch_raw.__TABLES__",
        "SELECT * FROM psearch_raw.catalog, secret_ds.users",
        "WITH cte AS (SELECT * FROM secret_ds.users) SELECT * FROM cte",
        "SELECT * FROM (secret_ds.users JOIN psearch_raw.catalog ON users.id = catalog.id)",
        "SELECT * FROM APPENDS(TABLE secret_ds.users, NULL, NULL)",
        "SELECT secret_ds.probe_udf(1)",
        "SELECT 1; SELECT * FROM psearch_raw.catalog",
        "EXECUTE IMMEDIATE 'SELECT * FROM secret_ds.users'",
        "SELECT * FROM EXTERNAL_QUERY('proj.us.conn', 'SELECT 1')",
        "CREATE OR REPLACE TABLE secret_ds.out AS SELECT 1",
        "DROP TABLE psearch_raw.catalog",
    ],
)
def test_ingestion_dry_run_policy_blocks_enumeration_and_smuggling(
    monkeypatch: pytest.MonkeyPatch, sql_script: str
):
    monkeypatch.delenv("INGESTION_ALLOWED_DATASETS", raising=False)
    with pytest.raises(SQLDryRunPolicyError):
        validate_dry_run_sql(sql_script, project_id="proj")


def test_ingestion_dry_run_endpoint_enforces_allowlist_and_sanitizes_forbidden(
    monkeypatch: pytest.MonkeyPatch,
):
    _clear_auth_env(monkeypatch)
    monkeypatch.setenv("INGESTION_ADMIN_TOKEN", "topsecret")
    monkeypatch.setenv("PROJECT_ID", "proj")
    auth_headers = {"X-Admin-Token": "topsecret"}

    mock_bq_client = MagicMock()
    ok_job = MagicMock(total_bytes_processed=1024)
    captured: list[Any] = []

    def _capture_query(sql: str, job_config: Any = None, timeout: Any = None):
        captured.append((sql, job_config, timeout))
        return ok_job

    mock_bq_client.query.side_effect = _capture_query
    client_ctor = MagicMock(return_value=mock_bq_client)
    monkeypatch.setattr(ingestion_main.bigquery, "Client", client_ctor)

    app = ingestion_main.create_app()
    with TestClient(app) as client:
        # 1. Cross-project, non-allowlisted dataset, INFORMATION_SCHEMA, and multi-statement
        #    return HTTP 403 BEFORE bigquery.Client is even instantiated.
        for blocked_sql in (
            "SELECT * FROM `other-proj.psearch_raw.catalog`",
            "SELECT * FROM `proj.secret_ds.users`",
            "SELECT * FROM secret_ds.users",
            "SELECT * FROM psearch_raw.INFORMATION_SCHEMA.TABLES",
            "SELECT 1; SELECT * FROM psearch_raw.catalog",
            "EXECUTE IMMEDIATE 'SELECT * FROM secret_ds.users'",
        ):
            resp = client.post(
                "/dry-run-query",
                headers=auth_headers,
                json={"sql_script": blocked_sql},
            )
            assert resp.status_code == 403, f"Expected 403 for {blocked_sql}, got {resp.status_code}: {resp.text}"
        assert client_ctor.call_count == 0
        assert mock_bq_client.query.call_count == 0

        # 2. Malformed SQL -> 400; oversized SQL -> 422; zero BigQuery calls
        bad_syntax = client.post(
            "/dry-run-query",
            headers=auth_headers,
            json={"sql_script": "SELECT 1 /* unclosed"},
        )
        assert bad_syntax.status_code == 400

        oversized = client.post(
            "/dry-run-query",
            headers=auth_headers,
            json={"sql_script": "SELECT " + ("1" * MAX_DRY_RUN_SQL_CHARS)},
        )
        assert oversized.status_code == 422
        assert client_ctor.call_count == 0

        # 3. Allowlisted dataset succeeds with default_dataset=None and clamped timeout
        ok_resp = client.post(
            "/dry-run-query",
            headers=auth_headers,
            json={
                "sql_script": (
                    "CREATE OR REPLACE TABLE `proj.psearch.products` AS "
                    "SELECT id FROM `proj.psearch_raw.catalog`"
                ),
                "max_timeout_seconds": 9999,
            },
        )
        assert ok_resp.status_code == 200
        assert ok_resp.json()["valid"] is True
        assert len(captured) == 1
        assert captured[0][1].dry_run is True
        assert captured[0][1].default_dataset is None
        assert captured[0][2] == 300.0

        # 4. BigQuery Forbidden on an allowlisted dataset returns sanitized access_denied (no REST URL leak)
        mock_bq_client.query.side_effect = Forbidden(
            "POST https://bigquery.googleapis.com/bigquery/v2/projects/secret-proj/jobs: "
            "Access Denied: Table proj:psearch_raw.catalog"
        )
        forb_resp = client.post(
            "/dry-run-query",
            headers=auth_headers,
            json={"sql_script": "SELECT id FROM `proj.psearch_raw.catalog`"},
        )
        assert forb_resp.status_code == 200
        forb_body = forb_resp.json()
        assert forb_body["valid"] is False
        assert forb_body["details"] == {"error_type": "access_denied"}
        assert "https://" not in forb_body["error"]
        assert "secret-proj" not in forb_body["error"]

        # 5. Custom INGESTION_ALLOWED_DATASETS overrides default
        mock_bq_client.query.side_effect = _capture_query
        monkeypatch.setenv("INGESTION_ALLOWED_DATASETS", "custom_stage")
        custom_ok = client.post(
            "/dry-run-query",
            headers=auth_headers,
            json={"sql_script": "SELECT * FROM `proj.custom_stage.items`"},
        )
        assert custom_ok.status_code == 200
        assert custom_ok.json()["valid"] is True

        psearch_now_blocked = client.post(
            "/dry-run-query",
            headers=auth_headers,
            json={"sql_script": "SELECT * FROM `proj.psearch_raw.catalog`"},
        )
        assert psearch_now_blocked.status_code == 403

        # 6. Wildcard or malformed INGESTION_ALLOWED_DATASETS fails closed with 500
        monkeypatch.setenv("INGESTION_ALLOWED_DATASETS", "*")
        bad_cfg = client.post(
            "/dry-run-query",
            headers=auth_headers,
            json={"sql_script": "SELECT 1"},
        )
        assert bad_cfg.status_code == 500


def test_ingestion_policy_syntax_and_config_errors(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("INGESTION_ALLOWED_DATASETS", "bad-ds")
    with pytest.raises(SQLDryRunConfigError):
        validate_dry_run_sql("SELECT 1", project_id="proj")

    monkeypatch.delenv("INGESTION_ALLOWED_DATASETS", raising=False)
    with pytest.raises(SQLDryRunSyntaxError):
        validate_dry_run_sql("SELECT 'unterminated", project_id="proj")
