# Polaris 架构深度解析

本文档涵盖 Polaris 的内部工作原理、绑定机制、持久化存储以及与多引擎的交互方式。

---

## 一、Polaris RBAC — 原生内置功能

RBAC 是 Apache Polaris 的原生内置功能，不是外部插件。验证过程中直接操作的就是 Polaris 的 RBAC 系统。

### 验证过的 RBAC 链路

```
root (credentials)
  └─ service_admin (principal role)
       ├─ catalog_admin (catalog role)          ← bootstrap 自动创建
       │    ├─ CATALOG_MANAGE_ACCESS
       │    └─ CATALOG_MANAGE_METADATA
       │
       └─ data_access (catalog role)            ← 手动创建
            ├─ CATALOG_MANAGE_CONTENT           ← 加了才能建表
            ├─ CATALOG_MANAGE_ACCESS
            └─ CATALOG_MANAGE_METADATA
```

实际的 403 错误证明 RBAC 在工作：

```
ForbiddenException:
Principal 'root' with activated PrincipalRoles '[service_admin]'
and activated grants via '[service_admin, catalog_admin]'
is NOT authorized for op CREATE_TABLE_DIRECT_WITH_WRITE_DELEGATION
```

每个 API 操作都会过 RBAC 检查，root 当时没有 `CATALOG_MANAGE_CONTENT` grant 就被拦截了。

### 和其他 Catalog 的对比

| Catalog | RBAC | 实现方式 |
|---------|------|---------|
| **Polaris** | **原生内置** | Management API 直接管理 Principal/Role/Grant |
| Hive Metastore | ❌ 没有 | 需要外部 Apache Ranger / Sentry |
| AWS Glue | 依赖 IAM | 用 AWS IAM policy，不能自定义角色 |
| Nessie | 基础支持 | 通过 OAuth + ACL |
| Unity Catalog | 原生内置 | Databricks 商业产品 |

Hive Metastore 是最典型的反面——它只管元数据，权限全交给外部系统。Polaris 把权限管理做进了 Catalog 内部，不需要额外部署 Ranger 之类的组件。

### RBAC API 全是 Polaris Management API

```
/api/management/v1/
├── /principals         ← Polaris 的管理 API
├── /principal-roles    ← Polaris 的管理 API
└── /catalogs/{name}/catalog-roles  ← Polaris 的管理 API
    └── /{role}/grants  ← Polaris 的管理 API
```

标准的 Iceberg REST Catalog 协议只管 **Namespace + Table**，不管用户和权限。RBAC 是 Polaris 在标准协议之上额外提供的。

---

## 二、Polaris 的核心作用

### 1. 屏蔽 Iceberg 元数据文件的管理

没有 Polaris 时，建一张表你需要手动：

```
1. 写 metadata.json（定义 schema、分区、sort order）
2. 确保 metadata.json 放到正确的 S3 路径
3. 记住 metadata.json 的 S3 路径（比如 s3://bucket/db/table/metadata/00001-xxx.metadata.json）
4. 后续每次查询都要自己定位这个文件
5. 每次写入产生新 snapshot 后，更新指针到新的 metadata.json
```

有了 Polaris 后，建表只是一个 API 调用：

```bash
curl -X POST .../namespaces/db/tables -d '{
  "name":"orders",
  "schema":{...},
  "partition-spec":{...}
}'

# 返回 metadata 位置
→ {"metadata-location":"s3://.../metadata/00000-xxx.metadata.json"}
```

**metadata.json 的创建、路径管理、版本指针更新，全是 Polaris 默默做完的。** 你永远不需要手动操作 `metadata.json` 文件。

### 2. Polaris 的全部作用

```
                    ┌─────────────────────────┐
                    │        Polaris           │
                    │                         │
① 表发现 ─────────▶│  "demo_db 下有哪些表？"    │
② 元数据管理 ──────▶│  schema/分区/snapshot 指针  │
③ 原子操作 ────────▶│  建表/删表/改名 的原子性     │
④ 访问控制 ────────▶│  谁能建表？谁能读？RBAC      │
⑤ 多引擎入口 ──────▶│  Spark/Flink/Trino 统一发现  │
                    └─────────────────────────┘
```

**⑤ 多引擎入口** 是生产环境最重要的价值。Spark 建的表，Flink 能发现、写入，Trino 能查询——因为它们都问同一个 Polaris。

### 3. 读写数据先经过 Polaris 拿到 metadata 指针

```python
# 写数据
table = catalog.load_table('demo_db.orders')
# ↑ PyIceberg → 向 Polaris 发 GET 请求
#               Polaris 返回 metadata.json 的 S3 位置

table.append(data)
# ↑ PyIceberg → 拿到 metadata.json 位置后
#               从 MinIO 读取 metadata.json（知道表结构、分区）
#               生成 parquet 文件 → 直写 MinIO
#               生成 manifest → 直写 MinIO
#               生成新 metadata.json → 直写 MinIO
#               通知 Polaris 更新快照指针
```

**Polaris 只转发"当前 metadata.json 在哪"这个指针，数据流量完全不经过它：**

```
写数据路径:
  PyIceberg ──"orders 的 metadata 在哪？"──→ Polaris
  PyIceberg ←──"s3://.../00001-xxx.metadata.json"── Polaris
  PyIceberg ────────────────────────────────→ MinIO (写 parquet)
  PyIceberg ────────────────────────────────→ MinIO (写 manifest)
  PyIceberg ────────────────────────────────→ MinIO (写新 metadata.json)
  PyIceberg ──"新快照指针更新一下"──────→ Polaris

读数据路径:
  PyIceberg ──"orders 的 metadata 在哪？"──→ Polaris
  PyIceberg ←──"s3://.../00002-xxx.metadata.json"── Polaris
  PyIceberg ────────────────────────────────→ MinIO (读 metadata.json)
  PyIceberg ────────────────────────────────→ MinIO (读 manifest)
  PyIceberg ────────────────────────────────→ MinIO (读 parquet)
```

**Polaris 是个极其轻量的元数据路由层 — 它不存数据、不中转数据、每次操作只传几百字节的 JSON。** 这也是为什么它能处理百万级表 — 瓶颈在 S3，不在 Polaris。

---

## 三、多引擎与 Polaris 的交互

不管哪个引擎，交互方式完全一样：

```
Spark / Flink / Trino / PyIceberg
        │
        │  ① "demo_catalog 下有哪些表？"
        ▼
┌──────────────────┐
│     Polaris      │  ← REST API (HTTP/JSON)
│  (元数据路由)     │
└──────────────────┘
        │
        │  ② "orders 的 metadata.json 在 s3://.../0000x.meta.json"
        ▼
      MinIO/S3      ← 引擎直读 metadata → manifest → parquet
  (数据文件存储)
```

**引擎只需要配一个 Polaris endpoint，Iceberg 表和数据的操作全部通过 SQL 完成。** 不需要手动触碰任何 metadata 文件或 parquet 文件。

### Spark

```scala
spark-sql \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.13:1.7.0 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.demo=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.demo.catalog-impl=org.apache.iceberg.rest.RESTCatalog \
  --conf spark.sql.catalog.demo.uri=http://polaris:8181/api/catalog \
  --conf spark.sql.catalog.demo.warehouse=demo_catalog \
  --conf spark.sql.catalog.demo.credential=root:s3cr3t
```

进去后就是标准 SQL：

```sql
SHOW DATABASES;                           -- → GET /namespaces
CREATE DATABASE sales;                    -- → POST /namespaces
SHOW TABLES IN sales;                     -- → GET /namespaces/sales/tables

CREATE TABLE sales.orders (
  id INT, product STRING, amount DOUBLE, ts TIMESTAMP
) USING iceberg
PARTITIONED BY (days(ts));               -- → POST /namespaces/sales/tables

INSERT INTO sales.orders VALUES (1, 'iPhone', 6999, TIMESTAMP '2026-08-01');
                                          -- → GET metadata 指针
                                          -- → 写 parquet 到 MinIO
                                          -- → POST /tables/orders/metrics (提交快照)

SELECT * FROM sales.orders WHERE amount > 5000;
                                          -- → GET metadata 指针
                                          -- → 读 parquet 从 MinIO
```

### Flink

```sql
CREATE CATALOG demo WITH (
  'type' = 'iceberg',
  'catalog-type' = 'rest',
  'uri' = 'http://polaris:8181/api/catalog',
  'warehouse' = 'demo_catalog',
  'credential' = 'root:s3cr3t'
);

USE CATALOG demo;

-- 发现 Spark 建的 orders 表
SHOW TABLES;                              -- → GET /namespaces/default/tables
DESCRIBE orders;                          -- → GET /tables/orders (拿 schema)

-- Flink 流式写入 Iceberg
INSERT INTO orders VALUES (2, 'MacBook', 14999, NOW());

-- Flink 消费 Iceberg 表的增量变更 (CDC 场景)
SELECT * FROM orders/*+ OPTIONS('streaming'='true') */;
```

### Trino

```sql
-- trino 的 catalog 配置文件: etc/catalog/demo.properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://polaris:8181/api/catalog
iceberg.rest-catalog.warehouse=demo_catalog
iceberg.rest-catalog.security=OAUTH2
iceberg.rest-catalog.oauth2.credential=root:s3cr3t

-- S3 配置
hive.s3.endpoint=http://minio:9000
hive.s3.aws-access-key=minioadmin
hive.s3.aws-secret-key=minioadmin
hive.s3.path-style-access=true
```

配置完直接用 SQL 查询，不用管表是谁建的、存在哪：

```sql
SHOW TABLES FROM demo.sales;
SELECT * FROM demo.sales.orders WHERE amount > 5000;

-- 联邦查询 — 跨 catalog join（Trino 的强项）
SELECT o.product, u.name
FROM demo.sales.orders o
JOIN mysql.users u ON o.user_id = u.id;
```

### 完整交互时序（Spark → Flink → Trino）

```
0. 前期 — Polaris 里注册 demo_catalog

1. Spark 建表
   Spark ──"创建 orders (schema=int+string+double+ts, partition=day(ts))"──→ Polaris
   Spark ←──"ok, metadata 放 s3://.../orders/metadata/00000-xx.meta.json"── Polaris
   (表是空的，没数据)

2. Flink 流式写入
   Flink ──"orders 的 metadata 在哪？"──→ Polaris
   Flink ←──"s3://.../orders/metadata/00000-xx.meta.json"── Polaris
   Flink ────────────────────────────────→ MinIO (写 parquet 数据文件)
   Flink ────────────────────────────────→ MinIO (写 manifest 清单)
   Flink ────────────────────────────────→ MinIO (写新的 metadata.json: 00001)
   Flink ──"commit 新快照，指针更新到 00001"──→ Polaris

3. Trino 查询
   Trino ──"orders 的 metadata 在哪？"──→ Polaris
   Trino ←──"s3://.../orders/metadata/00001-xx.meta.json"── Polaris  (Flink 更新过的)
   Trino ────────────────────────────────→ MinIO (读 metadata → manifest → parquet)
   Trino 返回查询结果
```

### 关键结论

| 结论 | 说明 |
|------|------|
| **引擎不直接操作 Iceberg 元数据文件** | metadata.json 的创建、路径管理、版本切换全部由 Polaris 代理 |
| **引擎直写 MinIO** | parquet 数据文件的读写不经过 Polaris，Polaris 只是"引路人" |
| **任何引擎配同一个 Polaris endpoint** | Spark/Flink/Trino 配置完全同构 |
| **跨引擎互操作** | Spark 建的表 Flink 能接着写，Trino 能直接查，因为 Iceberg 格式是标准化的 |
| **Polaris 本身极其轻量** | 每次操作只传几百字节的 JSON，一个 Quarkus 进程跑在 512MB JVM 里就行 |

---

## 四、Polaris 如何"绑定"对应的 Iceberg 表

### 绑定的本质 — 就是一个指针

Polaris 内部维护了一个映射表 — `(catalog, namespace, table) → S3 metadata.json 路径`。没有更复杂的东西。

### 第 1 步：创建 Catalog 时指定 warehouse 位置

```bash
curl -X POST .../management/v1/catalogs -d '{
  "name": "demo_catalog",
  "properties": {
    "default-base-location": "s3://iceberg-warehouse/demo/"   ← 绑定 1
  }
}'
```

Polaris 内部记下：`demo_catalog 的 warehouse = s3://iceberg-warehouse/demo/`

### 第 2 步：建表时，Polaris 自动分配 metadata 路径并记住指针

```bash
curl -X POST .../namespaces/demo_db/tables -d '{"name":"orders","schema":{...}}'

→ {"metadata-location": "s3://iceberg-warehouse/demo/demo_db/orders/metadata/00000-48b918.metadata.json"}
```

Polaris 内部记下：`(demo_catalog, demo_db, orders) → s3://iceberg-warehouse/demo/demo_db/orders/metadata/00000-48b918.metadata.json`

### 第 3 步：每次查询，Polaris 返回这个指针

引擎拿到 S3 路径后，自己去 MinIO 读 metadata.json，然后根据里面的 manifest 列表去读数据文件。

### 绑定的上下文 — (Catalog, Namespace, Table) 三级

```
POST /api/catalog/v1/{catalog}/namespaces/{namespace}/tables
     └─ demo_catalog ─┘        └─ demo_db ─┘     └ orders ─┘
           ↑                       ↑                  ↑
      Catalog (仓库)          Namespace (数据库)    Table (表) ← 唯一绑定到这层
```

对应的 S3 路径也是三级：

```
s3://iceberg-warehouse/demo/demo_db/orders/metadata/00000.meta.json
    └─────── bucket ──────┘└catalog┘└── ns ───┘└table┘
```

**没有单独的 Catalog 绑定或 Namespace 绑定 — Catalog 只是 warehouse 路径前缀，Namespace 只是子目录，Table 才是真正有 metadata.json 的那个。**

### 最上层的绑定抽象是 Catalog

```
Catalog (最上层抽象)
  │
  │  demo_catalog 绑定到 → s3://iceberg-warehouse/demo/
  │
  ├── Namespace: demo_db → s3://.../demo/demo_db/ 目录
  │   ├── Table: orders → metadata.json 指针
  │   └── Table: users  → metadata.json 指针
  │
  └── Namespace: sales → s3://.../demo/sales/ 目录
      └── Table: revenue → metadata.json 指针
```

**Catalog 就是最上层的抽象。** 一个 Polaris 实例管理多个 Catalog：

```
Polaris 实例 (一个 JVM 进程)
  ├── Catalog "demo_catalog"  → 绑定 warehouse s3://bucket-a/warehouse/
  ├── Catalog "prod_catalog"  → 绑定 warehouse s3://bucket-b/prod/
  └── Catalog "lakehouse"     → 绑定 warehouse gs://my-gcs-bucket/
```

### 当写入发生时，绑定如何更新

```
初始状态:
  Polaris:  orders → metadata/00000-xxx.meta.json  (快照: -1，空表)

第一次写入:
  PyIceberg 写 parquet 到 MinIO
  PyIceberg 写 manifest 到 MinIO
  PyIceberg 写新的 metadata/00001-yyy.meta.json 到 MinIO (快照: 100)
  PyIceberg 通知 Polaris: "指针更新为 00001-yyy"

写入后:
  Polaris:  orders → metadata/00001-yyy.meta.json  (快照: 100)

第二次写入:
  ...同样流程...
  Polaris:  orders → metadata/00002-zzz.meta.json  (快照: 200)
```

每次写入，新 metadata.json 直接写到 MinIO，Polaris 只更新指针。Polaris 就记一个字符串。

### 绑定不存在的情况

如果在 MinIO 里手动放一个 metadata.json 文件，Polaris 不知道它存在 — 因为没有 register 过。同理，删除 Polaris 里的 catalog 定义，MinIO 上的数据文件还在，但没有任何引擎能找到它们。

```
有 Polaris 记录 ↔ 有绑定 → 可被发现、查询
无 Polaris 记录 ↔ 无绑定 → MinIO 上的文件是孤立的，不可发现
```

---

## 五、Polaris metadata 指针的持久化

### 默认：内存。重启即丢。

Polaris 启动时的 WARN：

```
WARN - The current metastore is intended for tests only.
       Offending configuration option: 'polaris.persistence.type'.
```

**当前本地环境用的是 eclipse-link 内存模式，不适合生产。** 每次 `docker compose down` 再 `up`，所有指针全丢，需要重新 setup + RBAC 初始化。

### 生产环境持久化后端

| 后端 | 说明 | 适合场景 |
|------|------|---------|
| **in-memory (eclipse-link)** | 默认，测试用 | 本地验证 |
| **PostgreSQL** | JDBC 持久化 | 生产环境首选 |
| **MongoDB** | NoSQL 持久化 | 已有 MongoDB 基础设施的团队 |
| **HDFS / 本地文件** | 文件系统 | 简单持久化 |

切换到 PostgreSQL 的配置：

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

## 六、PostgreSQL 里存什么

### 存的是指针（metadata-location 字符串），不是 Iceberg 元数据本身

建表 API 返回两个东西：

```json
{
  "metadata-location": "s3://.../orders/metadata/00000.meta.json",  ← 存 PostgreSQL
  "metadata": {                                                      ← 不存 PostgreSQL
    "table-uuid": "d80a973a-...",
    "schemas": [...],
    "partition-specs": [...],
    "sort-orders": [...],
    "current-snapshot-id": -1,
    "snapshots": [],
    "refs": {},
    "properties": {...}
  }
}
```

**Polaris/PostgreSQL 只存了第一行那个字符串。** 下面那个 `metadata` 对象是请求时 Polaris 从 S3 上的 `metadata.json` 文件里读出来，原样返回的。

### PostgreSQL 里实际存的东西

```
Polaris Metastore (PostgreSQL)
═══════════════════════════════════════════════════════════════

catalogs 表:
  demo_catalog  → {type: INTERNAL, warehouse: "s3://.../demo/"}
  prod_catalog  → {type: INTERNAL, warehouse: "s3://.../prod/"}

namespaces 表:
  (demo_catalog, demo_db)    → {properties: {owner: "me"}}
  (demo_catalog, api_learning_test) → {properties: {}}

tables 表:
  (demo_catalog, demo_db, orders) → {
    metadata_location: "s3://.../demo/demo_db/orders/metadata/00000.meta.json"
  }                                          ↑
                                              └── 就这一行是真正的"指针"
                                              └── Polaris 的全部记忆

principals 表:
  root       → {client_id: "root", ...}
  spark_user → {client_id: "7e87c...", ...}

principal_roles 表:
  service_admin → {federated: false}
  data_engineer → {federated: false}

catalog_roles 表:
  (demo_catalog, catalog_admin) → {}
  (demo_catalog, data_access)   → {}

grants 表:
  (demo_catalog, data_access) → {privilege: "CATALOG_MANAGE_CONTENT", type: "catalog"}
  (demo_catalog, data_access) → {privilege: "CATALOG_MANAGE_ACCESS", type: "catalog"}

role_assignments 表:
  service_admin → demo_catalog → catalog_admin
  service_admin → demo_catalog → data_access
  data_engineer → demo_catalog → data_access

principal_role_assignments 表:
  root       → service_admin
  spark_user → data_engineer
```

### "指针" 就是 `metadata_location` 字符串

```
s3://iceberg-warehouse/demo/demo_db/orders/metadata/00000-48b918d0.metadata.json
│─ bucket ─│warehouse│ ns │table│        │──────── filename ────────│
```

**Polaris 记住的就是这一个字符串。** 没有 schema，没有 snapshot 列表，没有任何 Iceberg 表的具体内容。

### 当引擎请求表详情时发生了什么

```
Trino 执行: SELECT * FROM demo.demo_db.orders

1. Trino → Polaris: GET /namespaces/demo_db/tables/orders
2. Polaris 查 PostgreSQL: "demo_db.orders 的 metadata_location 是啥？"
   → "s3://.../00000.meta.json"
3. Polaris 去 S3 读: s3://.../00000.meta.json   ← 读 Iceberg 元数据文件
4. Polaris 返回: {
     "metadata-location": "s3://.../00000.meta.json",  ← 来自 PostgreSQL
     "metadata": { схема, 分区, 快照列表, ... }         ← 来自 S3 文件
   }
5. Trino 拿到 metadata-location → 自己去 S3 读 metadata.json
6. Trino 根据 metadata.json 里的 manifest 列表 → 去 S3 读 manifest
7. Trino 根据 manifest 里的 parquet 路径 → 去 S3 读数据文件
```

Polaris 在步骤 3-4 帮你读了 S3 文件并返回，但它自己不存这些内容。每次请求都从 S3 实时读取（或热缓存）。

### 写入时 Polaris 做什么

```
PyIceberg: table.append(new_data)

1. PyIceberg 写 parquet 到 MinIO                   ← Polaris 不知道
2. PyIceberg 写 manifest 到 MinIO                  ← Polaris 不知道
3. PyIceberg 写新 metadata.json (00001) 到 MinIO   ← Polaris 不知道
4. PyIceberg → Polaris: POST /tables/orders/metrics
   "请把指针更新为 s3://.../00001.meta.json"
5. Polaris: UPDATE tables SET metadata_location =
   's3://.../00001.meta.json' WHERE ...            ← Polaris 唯一的写操作
```

Polaris 完全不知道表里有什么数据、几个 parquet 文件、快照历史是什么。它只管这一步：更新那个字符串。

### 总结

```
PostgreSQL 存的是:
  ✅ catalogs 定义         (name, warehouse 路径)
  ✅ namespaces 列表        (catalog/ns 映射)
  ✅ metadata_location 指针  (一个 S3 路径字符串)
  ✅ RBAC 全套             (principal/role/grant 关系)
  ❌ Iceberg schema        (在 S3 metadata.json 里)
  ❌ 分区定义               (在 S3 metadata.json 里)
  ❌ 快照列表               (在 S3 metadata.json 里)
  ❌ manifest 清单           (在 S3 manifest 文件里)
  ❌ 数据文件路径            (在 S3 manifest 文件里)
```

**Polaris 是极薄的元数据路由层 — PostgreSQL 里存的只是够定位"门牌号"的信息。Iceberg 表的完整元数据（schema、分区、快照、manifest）自始至终都在 S3 上，Polaris 只是帮你找到它们。**
