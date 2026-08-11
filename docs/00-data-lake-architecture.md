# 数据湖架构：Iceberg + Polaris + MinIO

## 架构全景

```
┌──────────────────────────────────────────────────┐
│                计算引擎层                          │
│   PyIceberg / Spark / Flink / Trino              │
│   (只负责计算，不存状态)                            │
└────────┬───────────────────────────┬─────────────┘
         │  元数据请求 (REST API)      │  数据读写 (S3 API)
         ▼                           ▼
┌─────────────────┐          ┌──────────────────┐
│   Catalog 层     │          │   存储层          │
│  (Polaris)       │          │  (MinIO / S3)    │
│                 │          │                  │
│ · 表名 → 位置    │          │ · parquet 数据文件 │
│ · schema 定义    │          │ · manifest 清单   │
│ · 快照指针       │          │ · metadata.json  │
│ · 权限 RBAC      │          │                  │
│                 │          │                  │
│ 存的是"指针"     │          │ 存的是"数据"      │
│ 一次请求几百字节  │          │ 文件大小无上限    │
└─────────────────┘          └──────────────────┘
```

三层分离：
- **计算引擎层** — 执行 SQL、生成查询计划、读写数据文件
- **Catalog 层** — 管理表名到 metadata 文件路径的映射 + 权限
- **存储层** — 存 parquet 数据文件 + manifest 清单 + metadata.json

---

## 核心原则：Polaris 只指路，不搬货

### 写入数据链路

```
PyIceberg 写数据到 demo_db.orders：

① "orders 的 metadata.json 在哪？" ──→ Polaris
   ←── "s3://iceberg-warehouse/.../00000.meta.json"

② PyIceberg 生成 parquet 数据文件 ────→ 直写 MinIO    ← Polaris 不知道
③ PyIceberg 生成 manifest 清单 ──────→ 直写 MinIO    ← Polaris 不知道
④ PyIceberg 生成新 metadata.json ────→ 直写 MinIO    ← Polaris 不知道

⑤ "快照指针更新为 00001 号" ──────────→ Polaris
   Polaris 内部: UPDATE pointer = '.../00001.meta.json'   ← 就改一个字符串
```

### 读取数据链路

```
① "orders 的 metadata.json 在哪？" ──→ Polaris
   ←── "s3://.../00001.meta.json"      (返回一个 S3 路径字符串)

② PyIceberg 自己去 MinIO 读 metadata.json  → 知道有哪些 snapshot
③ PyIceberg 自己去 MinIO 读 manifest       → 知道有哪些 parquet
④ PyIceberg 自己去 MinIO 读 parquet        → 拿到真正的数据
```

**Polaris 每次请求只传几十～几百字节的 JSON 指针，parquet 数据文件完全不走它。** 这也是为什么一个 512MB 的 JVM 进程能管理百万张表——瓶颈在 S3，不在 Polaris。

---

## Iceberg 表格式：MinIO 上的文件组织

写入 5 行数据后，MinIO 里的实际文件结构：

```
s3://iceberg-warehouse/demo/demo_db/orders/
├── metadata/
│   └── 00001-xxx.metadata.json    ← Polaris 记住的就是这个文件的路径
├── data/
│   ├── order_date=2026-08-01/
│   │   └── 00000-0-xxx.parquet    ← 1 行数据
│   ├── order_date=2026-08-02/
│   │   └── 00000-1-xxx.parquet    ← 1 行数据
│   ├── order_date=2026-08-03/
│   │   └── 00000-2-xxx.parquet
│   ├── order_date=2026-08-05/
│   │   └── 00000-3-xxx.parquet
│   └── order_date=2026-08-07/
│       └── 00000-4-xxx.parquet
```

每个分区一个目录，目录名就是分区值（Hive-style partitioning），引擎可以跳过不相关的分区，只读需要的 parquet 文件。

### metadata.json 内容

```json
{
  "table-uuid": "d80a973a-...",
  "schemas": [{ "type": "struct", "fields": [...] }],
  "partition-specs": [{ "fields": [{ "transform": "day", "source-id": 4 }] }],
  "current-snapshot-id": 2589773906430958459,
  "snapshots": [
    {
      "snapshot-id": 2589773906430958459,
      "sequence-number": 1,
      "manifest-list": "s3://.../manifests/xxx.avro"
    }
  ],
  "refs": { "main": { "snapshot-id": 2589773906430958459 } }
}
```

### manifest 文件内容

```
manifest (Avro 格式):
  data_file: s3://.../order_date=2026-08-01/00000-0.parquet  (records=1, size=1719)
  data_file: s3://.../order_date=2026-08-02/00000-1.parquet  (records=1, size=1724)
  data_file: s3://.../order_date=2026-08-03/00000-2.parquet  (records=1, size=1719)
  ...
```

---

## 三层命名空间与 S3 路径的对应关系

```
Catalog:    demo_catalog  ──→  s3://iceberg-warehouse/demo/
Namespace:  demo_db       ──→  s3://iceberg-warehouse/demo/demo_db/
Table:      orders        ──→  s3://iceberg-warehouse/demo/demo_db/orders/
                                   └── metadata/00001.meta.json  ← 唯一指针
```

- **Catalog** — 就是 warehouse 路径前缀，一个 Polaris 实例管理多个 Catalog
- **Namespace** — 就是 S3 上的子目录，逻辑上对应"数据库"
- **Table** — 唯一绑定到 `metadata.json` 指针的实体

```
Polaris 实例 (一个 JVM 进程)
  ├── Catalog "demo_catalog"  → 绑定 warehouse s3://bucket-a/warehouse/
  ├── Catalog "prod_catalog"  → 绑定 warehouse s3://bucket-b/prod/
  └── Catalog "lakehouse"     → 绑定 warehouse gs://my-gcs-bucket/
```

---

## 快照与时间旅行

每次写入产生一个新 `metadata.json`，旧文件不删除：

```
初始状态:
  Polaris: orders → metadata/00000.meta.json  (空表)

第一次写入 (5行):
  Polaris: orders → metadata/00001.meta.json  (snapshot 100)
  metadata/00000.meta.json 仍然存在

第二次写入 (追加3行):
  Polaris: orders → metadata/00002.meta.json  (snapshot 200)
  metadata/00000.meta.json 和 00001.meta.json 都还活着
```

**时间旅行查询**：指定 snapshot-id 就能读到历史版本的数据。

---

## RBAC 权限模型

```
Principal (用户/服务账号)
  └─ Principal Role (角色)
       └─ Catalog Role (catalog 级角色)
            └─ Grant (具体权限)
```

### 本项目的实际权限链路

```
root (用户, clientId=root, clientSecret=s3cr3t)
  └─ service_admin (principal role, bootstrap 自动创建)
       ├─ catalog_admin (catalog role, bootstrap 自动创建)
       │    ├─ CATALOG_MANAGE_ACCESS    — 管理访问权限
       │    └─ CATALOG_MANAGE_METADATA  — 管理元数据
       │
       └─ data_access (catalog role, init_rbac.sh 手动创建)
            ├─ CATALOG_MANAGE_CONTENT   — 建表/写数据 (必须)
            ├─ CATALOG_MANAGE_ACCESS
            └─ CATALOG_MANAGE_METADATA

spark_user (服务账号, init_rbac.sh 创建)
  └─ data_engineer (principal role)
       └─ data_access (catalog role)
```

### RBAC API（全是 Polaris Management API，不在标准 Iceberg 协议中）

```
/api/management/v1/
├── /principals                  ← 管理用户/服务账号
├── /principal-roles             ← 管理 principal role
│   └── /{role}/catalog-roles/{catalog}  ← 将 catalog role 赋给 principal role
├── /catalogs/{name}/catalog-roles       ← 管理 catalog role
│   └── /{role}/grants                    ← 管理具体权限
```

---

## 多引擎共享同一套数据

不管哪个引擎，交互方式完全一致：

```
Spark / Flink / Trino / PyIceberg
        │
        │  ① "有哪些表？" "orders 的 metadata 在哪？"
        ▼
┌──────────────────┐
│     Polaris      │  ← REST API (HTTP/JSON)
│  (元数据路由)     │
└──────────────────┘
        │
        │  ② "s3://.../00001.metadata.json"
        ▼
      MinIO/S3      ← 引擎直读 metadata → manifest → parquet
  (数据文件存储)
```

### 跨引擎互操作示例

```
1. Spark 建表 orders
2. Flink 流式写入数据 → 更新快照到 00001
3. Trino 查询 → 读到的是 Flink 刚写入的最新快照
```

**Spark 建的表，Flink 能接着写，Trino 能直接查——因为 Iceberg 格式是标准化的，Polaris 提供的是统一的入口。**

### 引擎配置要点

所有引擎都只需要配同一个 Polaris endpoint：

| 引擎 | 关键配置 |
|------|---------|
| PyIceberg | `catalog = load_catalog("demo_catalog", type="rest", uri="http://...")` |
| Spark | `spark.sql.catalog.demo.catalog-impl=org.apache.iceberg.rest.RESTCatalog` |
| Flink | `CREATE CATALOG demo WITH ('catalog-type'='rest', 'uri'='http://...')` |
| Trino | `iceberg.rest-catalog.uri=http://...` |

---

## 计算存储分离的优势

| 特性 | 实现方式 |
|------|---------|
| **多引擎共享** | Spark/Flink/Trino 配同一个 Polaris endpoint，自动发现彼此的表 |
| **计算存储分离** | 引擎无状态，挂了重启不丢数据（数据在 MinIO/S3） |
| **弹性扩展** | Polaris 是轻量 HTTP 服务；引擎实例可以任意扩缩 |
| **原子写入** | Iceberg 的乐观并发 + Polaris 的指针 CAS 保证不会写脏数据 |
| **时间旅行** | 每次写入产生新 snapshot，旧 metadata.json 不删，可回溯任意历史版本 |
| **Schema 演化** | 加列、改类型、改分区都不需要重写历史数据 |
| **分区演进** | 可以改分区策略，新数据按新规则写，旧分区不变 |

---

## 生产化路径

当前本地环境的非生产点及对应升级方案：

| 当前 (本地) | 生产 | 配置 |
|------------|------|------|
| Polaris 元数据存内存 (eclipse-link) | PostgreSQL / MongoDB | `POLARIS_PERSISTENCE_TYPE=jdbc` |
| MinIO 单机 | AWS S3 / 阿里云 OSS / GCS | 改 warehouse S3 endpoint |
| 明文凭证 `root:s3cr3t` | Vault / K8s Secret 注入 | 环境变量注入 |
| Docker Compose | Kubernetes + Helm | — |
| 单 Polaris 实例 | 多实例 + 负载均衡 | 无状态，水平扩展即可 |

### PostgreSQL 持久化配置

```yaml
# docker-compose.yml
polaris:
  environment:
    QUARKUS_DATASOURCE_JDBC_URL: "jdbc:postgresql://postgres:5432/polaris"
    QUARKUS_DATASOURCE_USERNAME: "polaris"
    QUARKUS_DATASOURCE_PASSWORD: "secret"
    POLARIS_PERSISTENCE_TYPE: "jdbc"
```

---

## PostgreSQL 里实际存什么

Polaris 只存"指针"，不存 Iceberg 元数据内容：

```
PostgreSQL 里存:
  ✅ catalogs 定义           (name, warehouse 路径)
  ✅ namespaces 列表          (catalog/ns 映射)
  ✅ metadata_location 指针   (一个 S3 路径字符串)
  ✅ RBAC 全套               (principal/role/grant 关系)

PostgreSQL 里不存 (都在 MinIO/S3 上):
  ❌ Iceberg schema          (在 metadata.json 里)
  ❌ 分区定义                 (在 metadata.json 里)
  ❌ 快照列表                 (在 metadata.json 里)
  ❌ manifest 清单            (在 manifest 文件里)
  ❌ 数据文件路径             (在 manifest 文件里)
```

**Polaris 是极薄的元数据路由层**——PostgreSQL 里存的只是够定位"门牌号"的信息。Iceberg 表的完整元数据（schema、分区、快照、manifest）自始至终都在对象存储上，Polaris 只是帮你找到它们。

---

## 本地环境信息

| 项目 | 版本/值 |
|------|--------|
| 硬件 | MacBook Pro M5 (Apple Silicon / ARM64) |
| Polaris | `apache/polaris:1.7.0` |
| MinIO | `minio/minio:latest` |
| Python | 3.11 |
| PyIceberg | 0.11.1 |

| 服务 | 地址 | 凭证 |
|------|------|------|
| MinIO S3 API | `localhost:9000` | minioadmin / minioadmin |
| MinIO Console | `http://localhost:9001` | minioadmin / minioadmin |
| Polaris REST API | `localhost:8181` | root / s3cr3t |
| Polaris Health | `http://localhost:8182/q/health` | — |
