"""config.lake: MinIO vs real S3 selection. No network, no AWS account needed."""

from __future__ import annotations

from typing import Any

import pytest

from config import lake


class FakeConn:
    """Records every statement and its parameters."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, list[Any] | None]] = []

    def execute(self, sql: str, params: list[Any] | None = None) -> None:
        self.calls.append((sql, params))

    def secret_call(self) -> tuple[str, list[Any] | None]:
        return next(c for c in self.calls if c[0].startswith("CREATE SECRET"))


@pytest.fixture(autouse=True)
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "LAKE_BACKEND",
        "LAKE_BUCKET",
        "AWS_REGION",
        "AWS_DEFAULT_REGION",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "MINIO_ENDPOINT",
        "MINIO_ACCESS_KEY",
        "MINIO_SECRET_KEY",
    ):
        monkeypatch.delenv(name, raising=False)


def test_defaults_to_minio_and_lakehouse_bucket() -> None:
    assert lake.backend() == "minio"
    assert lake.bucket() == "lakehouse"
    assert lake.lake_root() == "s3a://lakehouse"


def test_invalid_backend_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LAKE_BACKEND", "gcs")
    with pytest.raises(ValueError, match="LAKE_BACKEND"):
        lake.backend()


def test_bucket_and_scheme_follow_the_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LAKE_BUCKET", "my-lake")
    assert lake.lake_root() == "s3a://my-lake"
    assert lake.lake_root("s3") == "s3://my-lake"


def test_minio_spark_options_use_explicit_keys_and_path_style() -> None:
    options = lake.spark_s3a_options()
    assert options["spark.hadoop.fs.s3a.endpoint"] == "http://localhost:9000"
    assert options["spark.hadoop.fs.s3a.path.style.access"] == "true"
    assert options["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "false"
    assert "SimpleAWSCredentialsProvider" in (
        options["spark.hadoop.fs.s3a.aws.credentials.provider"]
    )


def test_s3_spark_options_use_regional_endpoint_ssl_and_credential_chain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LAKE_BACKEND", "s3")
    monkeypatch.setenv("AWS_REGION", "eu-west-3")
    options = lake.spark_s3a_options()
    assert options["spark.hadoop.fs.s3a.endpoint"] == "s3.eu-west-3.amazonaws.com"
    assert options["spark.hadoop.fs.s3a.path.style.access"] == "false"
    assert options["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "true"
    assert options["spark.hadoop.fs.s3a.aws.credentials.provider"].endswith(
        "DefaultAWSCredentialsProviderChain"
    )
    # No key material is ever put into the Spark config in S3 mode.
    assert not any("access.key" in k or "secret.key" in k for k in options)


def test_s3_without_a_region_fails_with_a_clear_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LAKE_BACKEND", "s3")
    with pytest.raises(ValueError, match="AWS_REGION"):
        lake.spark_s3a_options()


def test_duckdb_minio_secret_uses_path_style_without_ssl() -> None:
    conn = FakeConn()
    lake.configure_duckdb(conn)
    sql, params = conn.secret_call()
    assert "URL_STYLE 'path'" in sql and "USE_SSL false" in sql
    assert params == ["minioadmin", "minioadminpassword", "localhost:9000"]


def test_duckdb_explicit_minio_args_win_even_when_backend_is_s3(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LAKE_BACKEND", "s3")
    conn = FakeConn()
    lake.configure_duckdb(conn, minio_endpoint="http://minio:9000")
    _, params = conn.secret_call()
    assert params is not None and params[2] == "minio:9000"


def test_duckdb_s3_uses_env_keys_and_region(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LAKE_BACKEND", "s3")
    monkeypatch.setenv("AWS_REGION", "eu-west-3")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIAEXAMPLE")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "not-a-real-secret")
    conn = FakeConn()
    lake.configure_duckdb(conn)
    sql, params = conn.secret_call()
    assert "ENDPOINT" not in sql and "SESSION_TOKEN" not in sql
    assert params == ["AKIAEXAMPLE", "not-a-real-secret", "eu-west-3"]


def test_duckdb_s3_passes_a_session_token_when_present(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LAKE_BACKEND", "s3")
    monkeypatch.setenv("AWS_REGION", "eu-west-3")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "ASIAEXAMPLE")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "not-a-real-secret")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "token")
    conn = FakeConn()
    lake.configure_duckdb(conn)
    sql, params = conn.secret_call()
    assert "SESSION_TOKEN" in sql
    assert params is not None and params[2] == "token"


def test_duckdb_s3_falls_back_to_the_aws_credential_chain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LAKE_BACKEND", "s3")
    monkeypatch.setenv("AWS_REGION", "eu-west-3")
    conn = FakeConn()
    lake.configure_duckdb(conn)
    sql, params = conn.secret_call()
    assert "PROVIDER credential_chain" in sql
    assert params == ["eu-west-3"]
    assert ("LOAD aws", None) in conn.calls
