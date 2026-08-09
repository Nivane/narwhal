# Polaris + MinIO 本地环境搭建

## 架构

```
┌─────────────────────────────────────────────┐
│              计算引擎                         │
│   PyIceberg (Python)                         │
└──────┬──────────────────────────┬───────────┘
       │  元数据请求                │  数据读写
       ▼                          ▼
┌──────────────┐          ┌──────────────┐
│   Catalog     │          │  对象存储      │
│  (Polaris)    │          │  (MinIO/S3)   │
│              │          │              │
│ · 表名→位置   │          │ · parquet    │
│ · schema     │          │ · avro       │
│ · 快照指针    │          │ · metadata   │
│ · 权限 RBAC  │          │              │
└──────────────┘          └──────────────┘
```

**Polaris 永远不碰数据文件** — parquet 是 PyIceberg 直接写到 MinIO 的。

---

## 环境信息

| 项目 | 版本/值 |
|------|--------|
| 硬件 | MacBook Pro M5 (Apple Silicon / ARM64) |
| Polaris | `apache/polaris:1.7.0`（原生 ARM64 镜像） |
| MinIO | `minio/minio:latest` |
| Python | 3.11 |
| PyIceberg | 0.11.1 |
| Polaris 内部运行时 | Quarkus 3.37.4 + OpenJDK 21 |

---

## docker-compose.yml 详解

```yaml
services:
  minio:
    image: minio/minio:latest
    container_name: minio
    command: server /data --console-address ":9001"
    ports:
      - "9000:9000"   # S3 API
      - "9001:9001"   # Web Console
    environment:
      MINIO_ROOT_USER: minioadmin
      MINIO_ROOT_PASSWORD: minioadmin
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:9000/minio/health/live"]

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

  polaris:
    image: apache/polaris:1.7.0
    container_name: polaris
    ports:
      - "8181:8181"   # REST API
      - "8182:8182"   # Management / Health
    environment:
      POLARIS_BOOTSTRAP_CREDENTIALS: "POLARIS,root,s3cr3t"
      JAVA_OPTS: "-Xmx512m"
      # Polaris 服务端需要 S3 配置以操作 MinIO（建表时服务端需要验证存储）
      AWS_REGION: "us-east-1"
      AWS_ENDPOINT_URL: "http://minio:9000"
      AWS_ACCESS_KEY_ID: "minioadmin"
      AWS_SECRET_ACCESS_KEY: "minioadmin"
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8182/q/health"]
    depends_on:
      minio:
        condition: service_healthy

  setup:
    image: alpine/curl:latest
    depends_on:
      polaris:
        condition: service_healthy
    entrypoint: ["/bin/sh", "/scripts/setup.sh"]
    volumes:
      - ./scripts:/scripts:ro
```

---

## Polaris 启动日志解读

```
INFO polaris-server 1.7.0 on JVM (powered by Quarkus 3.37.4) started in 1.085s.
Listening on: http://0.0.0.0:8181
Management interface listening on http://0.0.0.0:8182.

WARN:
- A public/private key file wasn't provided and will be generated.
  → 生产环境需要配置 RSA 密钥对
- The current metastore is intended for tests only.
  → 默认 in-memory 存储，重启数据丢失
- The realm context resolver is configured to map requests without a realm
  header to the default realm.
  → 请求可以不指定 realm，自动映射到 POLARIS

Bootstrap:
  Realm 'POLARIS' automatically bootstrapped.
  root principal credentials: (来自 POLARIS_BOOTSTRAP_CREDENTIALS 环境变量)
```

---

## 环境变量 `POLARIS_BOOTSTRAP_CREDENTIALS`

格式：`REALM,CLIENT_ID,CLIENT_SECRET`

```
POLARIS_BOOTSTRAP_CREDENTIALS=POLARIS,root,s3cr3t
```

这会：
1. 创建 realm `POLARIS`（如果不存在）
2. 创建 root principal，clientId=`root`，clientSecret=`s3cr3t`
3. 自动分配 `service_admin` principal role
4. 自动创建默认的 `catalog_admin` catalog role

如果不设置这个环境变量，Polaris 会自动生成随机凭证并打印到 stdout：
```
realm: POLARIS root principal credentials: a01ae8093fba9b06:e655f7996012dbc303125fc64768bbba
```

---

## setup.sh — 自动初始化

Docker 内的 setup 容器执行以下操作：

```bash
# 1. 获取 OAuth token
TOKEN=$(curl -s http://polaris:8181/api/catalog/v1/oauth/tokens \
  -d "grant_type=client_credentials&scope=PRINCIPAL_ROLE:ALL&client_id=root&client_secret=s3cr3t")

# 2. 创建 Iceberg Catalog
curl -s -X POST http://polaris:8181/api/management/v1/catalogs \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "demo_catalog",
    "type": "INTERNAL",
    "properties": {
      "default-base-location": "s3://iceberg-warehouse/demo/"
    },
    "storageConfigInfo": {
      "storageType": "S3",
      "pathStyleAccess": true,
      "allowedLocations": ["s3://iceberg-warehouse/demo/"]
    }
  }'
```

---

## Python 依赖

```
pyiceberg[pyiceberg-core]>=0.8.0
pyarrow>=17.0.0
boto3>=1.35.0
```

注意：
- `pyiceberg[pyiceberg-core]` 提供 Rust 原生的 partition transform（如 `day()` 函数）
- `boto3` 用于 S3 认证，PyIceberg 通过 PyArrow S3FileSystem 访问 MinIO
- 不需要 `pyiceberg[s3]` 这个 extra（pyiceberg 0.11.1 已移除该 extra）

---

## S3 配置的两种方式

### 方式 1：环境变量（PyArrow 可能不生效）

```python
os.environ["AWS_ENDPOINT_URL"] = "http://localhost:9000"
os.environ["AWS_ACCESS_KEY_ID"] = "minioadmin"
os.environ["AWS_SECRET_ACCESS_KEY"] = "minioadmin"
```

**PyArrow S3FileSystem 不会自动读取这些环境变量**，需要用方式 2。

### 方式 2：通过 PyIceberg catalog properties（推荐）

```python
catalog = load_catalog("demo_catalog", **{
    "type": "rest",
    "uri": "http://localhost:8181/api/catalog",
    "token": token,
    "warehouse": "demo_catalog",
    # 直接传 S3 配置
    "s3.endpoint": "http://localhost:9000",
    "s3.access-key-id": "minioadmin",
    "s3.secret-access-key": "minioadmin",
    "s3.region": "us-east-1",
    "s3.path-style-access": "true",
})
```

### 验证 S3 连通性

```python
import pyarrow.fs
fs = pyarrow.fs.S3FileSystem(
    endpoint_override='http://localhost:9000',
    access_key='minioadmin',
    secret_key='minioadmin',
    region='us-east-1',
    scheme='http',
)
info = fs.get_file_info('iceberg-warehouse/')
print(info)  # 应该显示 FileType.Directory
```

---

## Polaris 在 Iceberg 中的角色

一句话：**Polaris 是 Iceberg 表的"电话簿"** — 它不存数据，只存"表在哪里、长什么样、谁可以访问"。

| 职责 | 说明 |
|------|------|
| **表发现** | "数据库里有哪些表？" |
| **Schema 管理** | 列名、类型、分区定义存在哪 |
| **快照指针** | 当前版本是哪个 `metadata.json` |
| **原子性操作** | 建表/删表/改表的原子性保证 |
| **访问控制** | 谁能建表、谁能读数据（RBAC） |

没有 Catalog 时，你需要手动记住每个表的 `metadata.json` 路径。这对于多表、多引擎共享场景不可行。

---

## 完整验证结果

```
Iceberg + Polaris 验证结果
═══════════════════════════════════════════════════════

📡 Catalog  →  Polaris REST API ✅
📂 Namespace → demo_db ✅
🔨 建表     → demo_db.orders (按天分区) ✅
✍️  写入    → 5 行数据，存 MinIO ✅
🔍 全表扫描 → 5 行 ✅
🔎 过滤查询 → amount >= 5000 → 3 行 ✅
📸 快照     → 1 snapshot ✅
📦 数据文件 → 5 parquet (每个分区 1 个) ✅
```
