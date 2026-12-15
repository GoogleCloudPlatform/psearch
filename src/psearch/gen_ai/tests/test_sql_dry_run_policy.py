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

"""Unit and HTTP integration tests for gen_ai SQL dry-run dataset allowlisting."""

from typing import Any
from unittest.mock import MagicMock

from fastapi.testclient import TestClient
import pytest

try:
    from psearch.gen_ai import main as gen_ai_main
    from psearch.gen_ai.services.sql.validation.dry_run_policy import (
        MAX_DRY_RUN_SQL_CHARS,
        SQLDryRunConfigError,
        SQLDryRunPolicyError,
        SQLDryRunSyntaxError,
        validate_dry_run_sql,
    )
    from psearch.gen_ai.services.sql.validation.sql_validator import SQLValidator
except ModuleNotFoundError:
    from gen_ai import main as gen_ai_main
    from gen_ai.services.sql.validation.dry_run_policy import (
        MAX_DRY_RUN_SQL_CHARS,
        SQLDryRunConfigError,
        SQLDryRunPolicyError,
        SQLDryRunSyntaxError,
        validate_dry_run_sql,
    )
    from gen_ai.services.sql.validation.sql_validator import SQLValidator


@pytest.mark.parametrize(
    "sql_script",
    [
        "SELECT 1",
        "SELECT 1 AS a, 'FROM other_proj.secret_ds.users; DROP TABLE x' AS literal;",
        "-- FROM other_proj.secret_ds.users\n/* JOIN secret_ds.t */\nSELECT id FROM `my-proj.psearch_raw.catalog`",
        "SELECT id, p.priceInfo.price, p.meta.update, `delete` FROM `my-proj.psearch_raw.catalog` AS p",
        (
            "SELECT EXTRACT(YEAR FROM created_at), TRIM(BOTH ' ' FROM title), "
            "SUBSTRING(title FROM 1 FOR 5), SAFE.PARSE_DATE('%Y-%m-%d', dt) "
            "FROM `my-proj.psearch_raw.catalog`"
        ),
        "SELECT * FROM `my-proj.psearch_raw.catalog` AS c, UNNEST(c.categories) AS cat",
        "SELECT * FROM `my-proj.psearch_raw.catalog` CROSS JOIN UNNEST(categories) AS cat",
        "SELECT * FROM psearch_raw.catalog JOIN `my-proj.psearch.products` USING (id)",
        "SELECT * FROM `my-proj:psearch_raw.catalog`",
        "SELECT * FROM `my-proj`.`psearch_raw`.`catalog`",
        "SELECT * FROM `my-proj.psearch_raw.catalog_*`",
        "SELECT * FROM `my-proj.psearch_raw.catalog$20261201`",
        (
            "CREATE OR REPLACE TABLE `my-proj.psearch.products` "
            "PARTITION BY DATE(CAST(created_at AS TIMESTAMP)) "
            "CLUSTER BY id "
            'OPTIONS(description="AS SELECT 1; DROP TABLE x") '
            "AS WITH base AS (SELECT id FROM `my-proj.psearch_raw.catalog`) "
            "SELECT id FROM base;"
        ),
        (
            "CREATE TEMP TABLE IF NOT EXISTS tmp_stage AS "
            "SELECT id FROM psearch_raw.catalog"
        ),
        "SELECT * FROM (SELECT id FROM psearch_raw.catalog) AS sub",
        "SELECT * FROM ML.PREDICT(MODEL `my-proj.psearch.ranker`, TABLE `my-proj.psearch_raw.catalog`)",
        "SELECT * FROM APPENDS(TABLE `my-proj.psearch_raw.catalog`, NULL, NULL)",
        "SELECT r'escaped\\'quote' AS s, b\"bytes\" AS raw_b FROM psearch_raw.catalog",
    ],
)
def test_allowed_sql_queries_pass_dry_run_policy(
    monkeypatch: pytest.MonkeyPatch, sql_script: str
):
    monkeypatch.delenv("GEN_AI_ALLOWED_DATASETS", raising=False)
    validate_dry_run_sql(sql_script, project_id="my-proj")


@pytest.mark.parametrize(
    "sql_script",
    [
        # Cross-project probes (even with an allowlisted dataset name)
        "SELECT * FROM `other-proj.psearch_raw.catalog`",
        "SELECT * FROM `bigquery-public-data.samples.shakespeare`",
        "SELECT * FROM other-proj-123.psearch_raw.catalog",
        "SELECT * FROM other_proj . psearch_raw . catalog",
        "SELECT * FROM `other-proj:psearch_raw.catalog`",
        "SELECT * FROM `other-proj`.`psearch_raw`.`catalog`",
        "SELECT * FROM `other-proj`.`psearch_raw.catalog`",
        # Non-allowlisted datasets in same project
        "SELECT * FROM secret_ds.users",
        "SELECT * FROM `my-proj.hr_salaries.employees`",
        "SELECT * FROM `my-proj:hr_salaries.employees`",
        "SELECT * FROM `my-proj`.`hr_salaries`.`employees`",
        # INFORMATION_SCHEMA and system tables
        "SELECT * FROM psearch_raw.INFORMATION_SCHEMA.TABLES",
        "SELECT * FROM `my-proj.psearch_raw.INFORMATION_SCHEMA.COLUMNS`",
        "SELECT * FROM `region-us`.INFORMATION_SCHEMA.SCHEMATA",
        "SELECT * FROM region-us.INFORMATION_SCHEMA.JOBS",
        "SELECT * FROM psearch_raw.__TABLES__",
        "SELECT * FROM psearch_raw.__TABLES_SUMMARY__",
        "SELECT * FROM psearch_raw.__PARTITIONS_SUMMARY__",
        # Nested subqueries, CTEs, joins, comma joins, parenthesized joins, UNION
        "WITH cte AS (SELECT * FROM secret_ds.users) SELECT * FROM cte",
        "SELECT (SELECT count(*) FROM secret_ds.users) FROM psearch_raw.catalog",
        "SELECT * FROM psearch_raw.catalog WHERE id IN (SELECT id FROM secret_ds.users)",
        "SELECT * FROM psearch_raw.catalog WHERE EXISTS (SELECT 1 FROM `other-proj.psearch_raw.t`)",
        "SELECT * FROM psearch_raw.catalog, secret_ds.users",
        "SELECT * FROM UNNEST([1, 2]) AS x, secret_ds.users",
        "SELECT * FROM psearch_raw.a JOIN psearch_raw.b ON a.id = b.id, secret_ds.users",
        "SELECT * FROM (secret_ds.users JOIN psearch_raw.catalog ON users.id = catalog.id)",
        "SELECT * FROM ((psearch_raw.catalog, secret_ds.users))",
        "SELECT id FROM psearch_raw.catalog UNION ALL SELECT id FROM secret_ds.users",
        "SELECT EXTRACT(YEAR FROM (SELECT ts FROM secret_ds.events)) FROM psearch_raw.catalog",
        # TABLE / MODEL / routine probes
        "SELECT * FROM APPENDS(TABLE secret_ds.users, NULL, NULL)",
        "SELECT * FROM ML.PREDICT(MODEL secret_ds.model1, TABLE psearch_raw.catalog)",
        "SELECT * FROM ML.PREDICT(MODEL psearch.model1, TABLE secret_ds.users)",
        "SELECT other_proj.secret_ds.probe_udf(1)",
        "SELECT secret_ds.probe_udf(1)",
        "SELECT BQ.SQL('SELECT 1')",
        "TABLE secret_ds.users",
        # CTAS disallowed destination or pre-AS smuggling
        "CREATE OR REPLACE TABLE secret_ds.out AS SELECT 1",
        "CREATE OR REPLACE TABLE `other-proj.psearch.out` AS SELECT 1",
        "CREATE TABLE psearch.out (x INT64 DEFAULT (SELECT 1 FROM secret_ds.users)) AS SELECT 1",
        "CREATE TABLE psearch.out LIKE secret_ds.users",
        "CREATE VIEW psearch.v AS SELECT 1",
        "CREATE FUNCTION psearch.f() AS (1)",
        # Multi-statement, dynamic SQL, scripting, DML/DDL
        "SELECT 1; SELECT * FROM secret_ds.users",
        "EXECUTE IMMEDIATE 'SELECT * FROM secret_ds.users'",
        "SELECT * FROM EXTERNAL_QUERY('my-proj.us.conn', 'SELECT 1')",
        "SET @@dataset_id = 'secret_ds'",
        "DROP TABLE psearch_raw.catalog",
        "DELETE FROM psearch_raw.catalog WHERE TRUE",
        "UPDATE psearch_raw.catalog SET title = 'x' WHERE TRUE",
        "INSERT INTO psearch_raw.catalog VALUES (1)",
        "CALL secret_ds.my_proc()",
        "EXPORT DATA OPTIONS(uri='gs://b/*.csv', format='CSV') AS SELECT 1",
        "BEGIN SELECT 1; END",
    ],
)
def test_disallowed_sql_queries_rejected_by_dry_run_policy(
    monkeypatch: pytest.MonkeyPatch, sql_script: str
):
    monkeypatch.delenv("GEN_AI_ALLOWED_DATASETS", raising=False)
    with pytest.raises(SQLDryRunPolicyError):
        validate_dry_run_sql(sql_script, project_id="my-proj")


@pytest.mark.parametrize(
    "sql_script",
    [
        "",
        "   \n\t  ",
        "SELECT 1 /* unclosed comment",
        "SELECT 'unterminated",
        "SELECT 'newline\nin single string'",
        "SELECT '''unterminated triple",
        "SELECT * FROM `unterminated",
        "SELECT * FROM ``",
        "SELECT * FROM `my-proj.psearch_raw.has space`",
        "SELECT * FROM `my-proj\\psearch_raw.t`",
        "SELECT 1\x00FROM psearch_raw.catalog",
        "SELECT 1\u202eFROM psearch_raw.catalog",
        "SELECT (1 FROM psearch_raw.catalog",
        "SELECT 1) FROM psearch_raw.catalog",
        "SELECT " + ("1" * MAX_DRY_RUN_SQL_CHARS),
    ],
)
def test_malformed_sql_rejected_fail_closed(
    monkeypatch: pytest.MonkeyPatch, sql_script: str
):
    monkeypatch.delenv("GEN_AI_ALLOWED_DATASETS", raising=False)
    with pytest.raises(SQLDryRunSyntaxError):
        validate_dry_run_sql(sql_script, project_id="my-proj")


def test_domain_scoped_project_and_custom_env_allowlist(
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setenv("GEN_AI_ALLOWED_DATASETS", "staging_a, staging_b")
    validate_dry_run_sql(
        "SELECT * FROM `example.com:my-proj.staging_a.items`",
        project_id="example.com:my-proj",
    )
    validate_dry_run_sql(
        "SELECT * FROM `example.com:my-proj:staging_b.items`",
        project_id="example.com:my-proj",
    )
    # Default psearch_raw is no longer allowed once overridden
    with pytest.raises(SQLDryRunPolicyError):
        validate_dry_run_sql(
            "SELECT * FROM `example.com:my-proj.psearch_raw.items`",
            project_id="example.com:my-proj",
        )
    # Cross-project domain-scoped reference rejected
    with pytest.raises(SQLDryRunPolicyError):
        validate_dry_run_sql(
            "SELECT * FROM `example.com:other-proj.staging_a.items`",
            project_id="example.com:my-proj",
        )

    # Wildcard or malformed dataset allowlist fails closed
    for bad_env in ("*", "psearch_raw,*", "bad-ds", "proj.ds"):
        monkeypatch.setenv("GEN_AI_ALLOWED_DATASETS", bad_env)
        with pytest.raises(SQLDryRunConfigError):
            validate_dry_run_sql("SELECT 1", project_id="my-proj")


def test_gen_ai_sql_validate_http_enforces_dry_run_policy_before_bigquery(
    monkeypatch: pytest.MonkeyPatch,
):
    for var in (
        "GEN_AI_ADMIN_TOKEN",
        "ADMIN_TOKEN",
        "GEN_AI_AUTH_AUDIENCE",
        "GEN_AI_ALLOWED_PRINCIPALS",
        "GEN_AI_ALLOWED_DOMAINS",
        "GEN_AI_ALLOWED_DATASETS",
    ):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("GEN_AI_ADMIN_TOKEN", "secret")
    monkeypatch.setenv("PROJECT_ID", "my-proj")
    monkeypatch.setenv("GENAI_LOCATION", "global")
    auth_headers = {"X-Admin-Token": "secret"}

    mock_genai_client = MagicMock()
    mock_bq_client = MagicMock()
    ok_job = MagicMock(total_bytes_processed=512, job_id="j1", location="US")
    captured_configs: list[Any] = []

    def _capture_query(sql: str, job_config: Any = None, timeout: Any = None):
        captured_configs.append((sql, job_config))
        return ok_job

    mock_bq_client.query.side_effect = _capture_query
    monkeypatch.setattr("google.genai.Client", lambda **kwargs: mock_genai_client)
    monkeypatch.setattr("google.cloud.bigquery.Client", lambda **kwargs: mock_bq_client)
    gen_ai_main.clear_service_cache()

    try:
        app = gen_ai_main.create_app()
        with TestClient(app) as client:
            # 1. Cross-project and non-allowlisted dataset probes return 403 and NEVER call BigQuery
            for blocked_sql in (
                "SELECT * FROM `other-proj.secret_ds.users`",
                "SELECT * FROM `my-proj.secret_ds.users`",
                "SELECT * FROM psearch_raw.INFORMATION_SCHEMA.TABLES",
                "SELECT 1; SELECT * FROM psearch_raw.catalog",
            ):
                resp = client.post(
                    "/sql/validate",
                    headers=auth_headers,
                    json={"sql_script": blocked_sql},
                )
                assert resp.status_code == 403, f"Expected 403 for {blocked_sql}, got {resp.status_code}: {resp.text}"
            assert mock_bq_client.query.call_count == 0

            # 2. Malformed SQL returns 400 and never calls BigQuery
            bad_syntax = client.post(
                "/sql/validate",
                headers=auth_headers,
                json={"sql_script": "SELECT * FROM `unterminated"},
            )
            assert bad_syntax.status_code == 400
            assert mock_bq_client.query.call_count == 0

            # 3. Allowlisted dataset query succeeds and enforces default_dataset=None
            ok_resp = client.post(
                "/sql/validate",
                headers=auth_headers,
                json={"sql_script": "SELECT id FROM `my-proj.psearch_raw.catalog`"},
            )
            assert ok_resp.status_code == 200
            assert ok_resp.json()["valid"] is True
            assert len(captured_configs) == 1
            assert captured_configs[0][1].dry_run is True
            assert captured_configs[0][1].default_dataset is None

            # 4. Invalid server GEN_AI_ALLOWED_DATASETS fails closed with 500
            monkeypatch.setenv("GEN_AI_ALLOWED_DATASETS", "*")
            cfg_resp = client.post(
                "/sql/validate",
                headers=auth_headers,
                json={"sql_script": "SELECT 1"},
            )
            assert cfg_resp.status_code == 500
            assert mock_bq_client.query.call_count == 1
    finally:
        gen_ai_main.clear_service_cache()


def test_sql_validator_direct_blocks_disallowed_dataset_without_bq_call(
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.delenv("GEN_AI_ALLOWED_DATASETS", raising=False)
    mock_bq_client = MagicMock()
    monkeypatch.setattr("google.cloud.bigquery.Client", lambda **kwargs: mock_bq_client)

    validator = SQLValidator(project_id="my-proj")
    with pytest.raises(SQLDryRunPolicyError):
        validator.validate_sql_dry_run("SELECT * FROM `other-proj.psearch_raw.catalog`")
    assert mock_bq_client.query.call_count == 0
