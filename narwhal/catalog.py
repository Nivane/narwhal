"""Polaris REST Catalog 连接 (共享单例)"""

import json
import subprocess

from pyiceberg.catalog import load_catalog

from narwhal.config import (
    POLARIS_TOKEN_URL, POLARIS_API, CATALOG_NAME, WAREHOUSE,
    ROOT_CLIENT_ID, ROOT_CLIENT_SECRET,
    MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY, MINIO_REGION,
    set_aws_env,
)

_catalog = None
_token = None


def get_token() -> str:
    """获取 Polaris OAuth token"""
    global _token
    if _token is not None:
        return _token
    resp = subprocess.run([
        "curl", "-s", POLARIS_TOKEN_URL,
        "-d", (f"grant_type=client_credentials&"
               f"scope=PRINCIPAL_ROLE:ALL&"
               f"client_id={ROOT_CLIENT_ID}&"
               f"client_secret={ROOT_CLIENT_SECRET}"),
    ], capture_output=True, text=True)
    _token = json.loads(resp.stdout)["access_token"]
    return _token


def get_catalog():
    """获取 PyIceberg catalog (单例，自动注入 S3 配置)"""
    global _catalog
    if _catalog is not None:
        return _catalog

    set_aws_env()

    _catalog = load_catalog(CATALOG_NAME, **{
        "type": "rest",
        "uri": POLARIS_API,
        "token": get_token(),
        "warehouse": WAREHOUSE,
        "s3.endpoint": MINIO_ENDPOINT,
        "s3.access-key-id": MINIO_ACCESS_KEY,
        "s3.secret-access-key": MINIO_SECRET_KEY,
        "s3.region": MINIO_REGION,
        "s3.path-style-access": "true",
    })
    return _catalog


def get_s3_filesystem():
    """获取 PyArrow S3FileSystem (直连 MinIO)"""
    import pyarrow.fs as fs
    return fs.S3FileSystem(
        endpoint_override=MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        region=MINIO_REGION,
        scheme="http",
    )
