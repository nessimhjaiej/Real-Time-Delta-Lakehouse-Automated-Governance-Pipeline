"""Where the lake lives: a local MinIO (default) or a real AWS S3 bucket.

Selected with environment variables (also read from .env when python-dotenv is
installed; an already-set variable always wins):

    LAKE_BACKEND   "minio" (default) or "s3"
    LAKE_BUCKET    bucket name; default "lakehouse" (MinIO). For S3 it must be a
                   globally unique bucket you own, e.g. "govlake-eu-west-3-mybucket"

    minio:  MINIO_ENDPOINT (default http://localhost:9000), MINIO_ACCESS_KEY,
            MINIO_SECRET_KEY  -- local dev defaults only, not real secrets
    s3:     AWS_REGION (required, e.g. eu-west-3) and credentials from the standard
            AWS chain: AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY (/ AWS_SESSION_TOKEN),
            ~/.aws/credentials, or an IAM role when running on AWS. No credential is
            ever written in code or committed; keep them in .env or ~/.aws.

Every Spark/DuckDB entry point gets its storage settings from here, so switching
backend is a change of environment, not of code.
"""

from __future__ import annotations

import os
from typing import Any

try:  # optional: lets `python -m src.pipelines.bronze` see the project's .env
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # pragma: no cover
    pass

DEFAULT_BUCKET = "lakehouse"
_BACKENDS = ("minio", "s3")
_S3A_IMPL = "org.apache.hadoop.fs.s3a.S3AFileSystem"
# hadoop-aws 3.3.4 uses AWS SDK v1; this chain reads env vars, ~/.aws profiles
# and instance/task roles. (SDK v1 cannot read `aws sso login` sessions: export
# them with `aws configure export-credentials --format env` instead.)
_AWS_CHAIN = "com.amazonaws.auth.DefaultAWSCredentialsProviderChain"


def backend() -> str:
    value = os.getenv("LAKE_BACKEND", "minio").strip().lower()
    if value not in _BACKENDS:
        raise ValueError(
            f"Invalid LAKE_BACKEND={value!r}. Supported values are {_BACKENDS}."
        )
    return value


def bucket() -> str:
    return os.getenv("LAKE_BUCKET", DEFAULT_BUCKET)


def region() -> str:
    value = (os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "").strip()
    if not value:
        raise ValueError(
            "LAKE_BACKEND=s3 needs AWS_REGION (the bucket's region, e.g. eu-west-3)."
        )
    return value


def lake_root(scheme: str = "s3a") -> str:
    """Root URI of the lake, e.g. ``s3a://govlake-eu-west-3-mybucket``."""
    return f"{scheme}://{bucket()}"


def minio_settings(
    endpoint: str | None = None,
    access_key: str | None = None,
    secret_key: str | None = None,
) -> tuple[str, str, str]:
    """MinIO endpoint + keys (local dev defaults unless overridden)."""
    return (
        endpoint or os.environ.get("MINIO_ENDPOINT") or "http://localhost:9000",
        access_key or os.environ.get("MINIO_ACCESS_KEY") or "minioadmin",
        secret_key or os.environ.get("MINIO_SECRET_KEY") or "minioadminpassword",
    )


def spark_s3a_options() -> dict[str, str]:
    """``spark.hadoop.fs.s3a.*`` settings for the active backend."""
    if backend() == "s3":
        return {
            "spark.hadoop.fs.s3a.endpoint": f"s3.{region()}.amazonaws.com",
            "spark.hadoop.fs.s3a.aws.credentials.provider": _AWS_CHAIN,
            "spark.hadoop.fs.s3a.path.style.access": "false",
            "spark.hadoop.fs.s3a.connection.ssl.enabled": "true",
            "spark.hadoop.fs.s3a.impl": _S3A_IMPL,
        }
    endpoint, access_key, secret_key = minio_settings()
    return {
        "spark.hadoop.fs.s3a.endpoint": endpoint,
        "spark.hadoop.fs.s3a.access.key": access_key,
        "spark.hadoop.fs.s3a.secret.key": secret_key,
        # Forces S3A to use the explicit keys above.
        "spark.hadoop.fs.s3a.aws.credentials.provider": (
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        ),
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.impl": _S3A_IMPL,
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
    }


def configure_duckdb(
    conn: Any,
    minio_endpoint: str | None = None,
    minio_access_key: str | None = None,
    minio_secret_key: str | None = None,
) -> None:
    """Load httpfs + delta on a DuckDB connection and register S3 credentials.

    Explicit ``minio_*`` arguments force MinIO mode (used by tests and tooling).
    """
    conn.execute("INSTALL httpfs")
    conn.execute("LOAD httpfs")
    conn.execute("INSTALL delta")
    conn.execute("LOAD delta")

    explicit_minio = any((minio_endpoint, minio_access_key, minio_secret_key))
    if backend() == "minio" or explicit_minio:
        endpoint, access_key, secret_key = minio_settings(
            minio_endpoint, minio_access_key, minio_secret_key
        )
        endpoint = endpoint.removeprefix("http://").removeprefix("https://")
        conn.execute(
            "CREATE SECRET lake_secret "
            "(TYPE s3, KEY_ID ?, SECRET ?, ENDPOINT ?, URL_STYLE 'path', USE_SSL false)",
            [access_key, secret_key, endpoint],
        )
        return

    key_id = os.getenv("AWS_ACCESS_KEY_ID")
    secret = os.getenv("AWS_SECRET_ACCESS_KEY")
    if key_id and secret:
        token = os.getenv("AWS_SESSION_TOKEN")
        if token:
            conn.execute(
                "CREATE SECRET lake_secret "
                "(TYPE s3, KEY_ID ?, SECRET ?, SESSION_TOKEN ?, REGION ?)",
                [key_id, secret, token, region()],
            )
        else:
            conn.execute(
                "CREATE SECRET lake_secret (TYPE s3, KEY_ID ?, SECRET ?, REGION ?)",
                [key_id, secret, region()],
            )
    else:  # ~/.aws/credentials or an IAM role
        conn.execute("INSTALL aws")
        conn.execute("LOAD aws")
        conn.execute(
            "CREATE SECRET lake_secret "
            "(TYPE s3, PROVIDER credential_chain, REGION ?)",
            [region()],
        )


# Written as a plain f-string over os.getenv so static tools (the toolkit lineage
# page) can resolve it; keep both equal to bucket() / lake_root().
LAKE_BUCKET = os.getenv("LAKE_BUCKET", DEFAULT_BUCKET)
LAKE_ROOT = f"s3a://{LAKE_BUCKET}"
"""Lake root resolved once at import, e.g. ``s3a://lakehouse``."""
