"""Polaris + MinIO 共享配置"""

import os

# ── MinIO S3 ──────────────────────────────────────────────────────────
MINIO_ENDPOINT = "http://localhost:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
MINIO_REGION = "us-east-1"

# ── Polaris ───────────────────────────────────────────────────────────
POLARIS_HOST = "http://localhost:8181"
POLARIS_API = f"{POLARIS_HOST}/api/catalog"
POLARIS_MGMT = f"{POLARIS_HOST}/api/management/v1"
POLARIS_TOKEN_URL = f"{POLARIS_HOST}/api/catalog/v1/oauth/tokens"
POLARIS_HEALTH = f"{POLARIS_HOST}:8182/q/health"

# ── Credentials ───────────────────────────────────────────────────────
ROOT_CLIENT_ID = "root"
ROOT_CLIENT_SECRET = "s3cr3t"
CATALOG_NAME = "demo_catalog"

# ── Warehouse ─────────────────────────────────────────────────────────
WAREHOUSE = "demo_catalog"


def set_aws_env():
    """PyArrow S3FileSystem 兼容: 设置 AWS 环境变量"""
    os.environ.setdefault("AWS_ENDPOINT_URL", MINIO_ENDPOINT)
    os.environ.setdefault("AWS_ACCESS_KEY_ID", MINIO_ACCESS_KEY)
    os.environ.setdefault("AWS_SECRET_ACCESS_KEY", MINIO_SECRET_KEY)
    os.environ.setdefault("AWS_REGION", MINIO_REGION)
    os.environ.setdefault("AWS_ALLOW_HTTP", "true")
