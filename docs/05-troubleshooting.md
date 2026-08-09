# 踩坑记录与解决方案

本文档记录了在 M5 MacBook Pro 上搭建 Iceberg + Polaris 本地验证环境过程中遇到的所有问题和解决方案。

---

## 问题 1：Docker pull apache/polaris 卡住/超时

**现象：**
```
docker pull apache/polaris:latest
# 卡住不动，无法取消
```

**原因：** 国内网络环境访问 Docker Hub 不稳定。

**解决：**
- 直接 pull 指定版本：`docker pull apache/polaris:1.7.0`（成功）
- 配置 Docker 镜像加速器：编辑 `~/.docker/daemon.json`，添加 `registry-mirrors`
- 如果完全拉不下来，可以下载 Polaris JAR 直接运行（Java 21 即可）

---

## 问题 2：Polaris 启动后需要 S3 配置

**现象：**
```
SdkClientException: Unable to load region from any of the providers
```

**原因：** Polaris 服务端在创建 Iceberg 表时需要和 S3（MinIO）交互来初始化存储位置。但 Polaris 容器内没有 AWS 凭证和 endpoint 配置。

**解决：** 在 docker-compose.yml 中给 Polaris 容器添加环境变量：
```yaml
environment:
  AWS_REGION: "us-east-1"
  AWS_ENDPOINT_URL: "http://minio:9000"
  AWS_ACCESS_KEY_ID: "minioadmin"
  AWS_SECRET_ACCESS_KEY: "minioadmin"
```

---

## 问题 3：PyIceberg OAuth scope 不兼容

**现象：**
```
pyiceberg.exceptions.OAuthError: invalid_scope: The scope is invalid
```

**原因：** PyIceberg 的 REST Catalog 客户端使用标准的 Iceberg OAuth scope（如 `catalog`），但 Polaris 要求 scope 为 `PRINCIPAL_ROLE:ALL`。PyIceberg 自动发起的 OAuth 流程会失败。

**解决：** 不使用 PyIceberg 的自动 OAuth（`credential` 参数），改为手动获取 token，用 `token` 参数：

```python
import subprocess, json

token_resp = json.loads(subprocess.run([
    "curl", "-s", "http://localhost:8181/api/catalog/v1/oauth/tokens",
    "-d", "grant_type=client_credentials&scope=PRINCIPAL_ROLE:ALL&client_id=root&client_secret=s3cr3t",
], capture_output=True, text=True).stdout)
token = token_resp["access_token"]

catalog = load_catalog("demo_catalog", **{
    "type": "rest",
    "uri": "http://localhost:8181/api/catalog",
    "token": token,           # ← 用 token，不用 credential
    "warehouse": "demo_catalog",
})
```

---

## 问题 4：PyArrow S3FileSystem 不认环境变量

**现象：**
```
OSError: AWS Error INVALID_ACCESS_KEY_ID during CreateMultipartUpload operation:
The AWS Access Key Id you provided does not exist in our records.
```

**原因：** 虽然设置了 `os.environ["AWS_ENDPOINT_URL"]` 等环境变量，但 PyArrow 使用的 AWS C++ SDK 不会自动读取这些变量。PyArrow 连接到了真正的 AWS S3 而不是本地 MinIO。

**解决：** 通过 PyIceberg catalog properties 显式传递 S3 配置：

```python
catalog = load_catalog("demo_catalog", **{
    "type": "rest",
    "uri": "http://localhost:8181/api/catalog",
    "token": token,
    "warehouse": "demo_catalog",
    # 加这些：
    "s3.endpoint": "http://localhost:9000",
    "s3.access-key-id": "minioadmin",
    "s3.secret-access-key": "minioadmin",
    "s3.region": "us-east-1",
    "s3.path-style-access": "true",
})
```

验证 S3 连通性（显式创建 S3FileSystem）：
```python
import pyarrow.fs
fs = pyarrow.fs.S3FileSystem(
    endpoint_override='http://localhost:9000',
    access_key='minioadmin',
    secret_key='minioadmin',
    region='us-east-1',
    scheme='http',
)
print(fs.get_file_info('iceberg-warehouse/'))  # → FileType.Directory
```

---

## 问题 5：root 没有建表权限（RBAC）

**现象：**
```
ForbiddenException: Principal 'root' with activated PrincipalRoles '[service_admin]'
and activated grants via '[service_admin, catalog_admin]'
is not authorized for op CREATE_TABLE_DIRECT_WITH_WRITE_DELEGATION
```

**原因：** Bootstrap 自动创建的 `catalog_admin` Catalog Role 只有 `CATALOG_MANAGE_ACCESS` 和 `CATALOG_MANAGE_METADATA`，缺少 `CATALOG_MANAGE_CONTENT`。

**解决：** 创建新的 Catalog Role 并赋予内容操作权限，然后分配给 `service_admin` Principal Role。

```bash
# 创建 data_access catalog role
curl -X POST .../catalogs/demo_catalog/catalog-roles -d '{"name":"data_access"}'

# 添加 CATALOG_MANAGE_CONTENT grant
curl -X PUT .../catalogs/demo_catalog/catalog-roles/data_access/grants \
  -d '{"type":"catalog","privilege":"CATALOG_MANAGE_CONTENT"}'

# 分配给 service_admin
curl -X PUT .../principal-roles/service_admin/catalog-roles/demo_catalog \
  -d '{"name":"data_access"}'
```

或创建专用的数据操作 Principal（推荐），详见 `docs/04-rbac-guide.md`。

---

## 问题 6：CREATE TABLE API 的 body 格式

**现象：**
```
HTTP 400: {"error":{"message":"HTTP 400 Bad Request","type":"WebApplicationException","code":400}}
```

**原因：** Iceberg REST Catalog API 的 CreateTable 请求 body 格式有严格的规范。

**错误格式：**
```json
{
  "partition-spec": [                         // ← 错误：这是数组
    {"source-id": 4, "field-id": 1000, "transform": "day", "name": "ts_day"}
  ],
  "sort-order": [...]                          // ← 错误：字段名是 write-order
}
```

**正确格式：**
```json
{
  "schema": {
    "identifier-field-ids": []                // ← 这个字段必须存在
  },
  "partition-spec": {                          // ← 对象，不是数组
    "spec-id": 0,
    "fields": [...]
  },
  "write-order": {                             // ← 用 write-order，不是 sort-order
    "order-id": 0,
    "fields": [...]
  },
  "stage-create": false                       // ← 不能省略
}
```

---

## 问题 7：Grant PUT API 的 body 格式

**现象：**
```
HTTP 400: （空 body，无详细错误信息）
```

**原因：** PUT grants 端点接受的是单个 grant 对象，不是数组。

**错误格式（HTTP 400）：**
```json
{"grants": [{"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}]}
```

**正确格式（HTTP 201）：**
```json
{"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}
```

每个 grant 需要单独 PUT 一次。

---

## 问题 8：Namespace 不存在时建表

**现象：**
```
HTTP 404: NoSuchNamespaceException: Namespace does not exist: api_learning_test
```

**原因：** 清理脚本删除了 namespace，但后续测试直接尝试在已删除的 namespace 中建表。

**解决：** 建表前确保 namespace 存在，或在脚本开头做防御性清理：

```bash
# 先删除再创建，确保干净状态
curl -s -X DELETE .../namespaces/test_ns -H "Authorization: Bearer $TOKEN"
curl -s -X POST .../namespaces -H "Authorization: Bearer $TOKEN" \
  -d '{"namespace":["test_ns"],"properties":{}}'
```

---

## 问题 9：PyIceberg 的 pyiceberg-core 缺失

**现象：**
```
pyiceberg.exceptions.NotInstalledError: pyiceberg_core needs to be installed.
pip install "pyiceberg[pyiceberg-core]"
```

**原因：** 分区 transform（如 `day()`）需要 Rust 原生库 `pyiceberg-core`。

**解决：**
```bash
pip install "pyiceberg[pyiceberg-core]"
```

不要写成 `pyiceberg[s3]`（pyiceberg 0.11.1 已移除 s3 extra）。

---

## 问题 10：PyArrow 数据类型不匹配

**现象：**
```
ValueError: Mismatch in fields:
  Table field:     1: id: required int
  Dataframe field: 1: id: optional long
```

**原因：** PyArrow 默认创建 `int64`（long）和 `optional`（可空）字段，但 Iceberg 表定义的是 `int`（32-bit integer）和 `required`。

**解决：**

方式 A：调整 Python 数据类型匹配表 schema：
```python
data = pa.table({
    "id": pa.array([1, 2, 3, 4, 5], type=pa.int32()),
})
```

方式 B：调整表 schema 放宽约束：
```python
schema = Schema(
    NestedField(1, "id", IntegerType()),  # 不加 required=True
)
```

---

## 问题 11：polaris-config.yml 被忽略

**现象：** 配置了 `polaris-config.yml` 并挂载到容器，但不生效。

**原因：** Polaris 1.7.0 使用 Quarkus 配置系统，主要通过环境变量配置，不依赖外部 YAML 文件。bootstrap 信息通过 `POLARIS_BOOTSTRAP_CREDENTIALS` 环境变量注入。

**解决：** 删除 polaris-config.yml，所有配置通过 docker-compose 的 `environment` 块传递。

---

## 问题 12：alpine/curl 容器没有 mc 命令

**现象：**
```
/scripts/setup.sh: line 15: mc: not found
```

**原因：** `alpine/curl` 镜像只包含 curl，不包含 MinIO Client (`mc`)。

**解决：** 将 MinIO bucket 创建拆成独立容器，使用 `minio/mc` 镜像：

```yaml
minio-create-bucket:
  image: minio/mc:latest
  depends_on:
    minio:
      condition: service_healthy
  entrypoint: >
    /bin/sh -c "
    mc alias set local http://minio:9000 minioadmin minioadmin;
    mc mb --ignore-existing local/iceberg-warehouse;
    "
```

---

## 环境清单

| 组件 | 版本 | 备注 |
|------|------|------|
| macOS | Darwin 25.5.0 | ARM64 |
| Docker Desktop | - | - |
| Polaris | 1.7.0 | 原生 ARM64 |
| MinIO | latest | - |
| Python | 3.11.9 | pyenv |
| PyIceberg | 0.11.1 | - |
| PyArrow | - | - |
| boto3 | 1.35+ | - |
