# Polaris REST API 完整参考

## API 总览

Polaris 提供两大类 API：

| API 类型 | 路径前缀 | 端口 | 用途 |
|---------|---------|------|------|
| Management API | `/api/management/v1/` | 8181 | 管理服务本身：Catalog、用户、角色、权限 |
| Iceberg REST Catalog API | `/api/catalog/v1/` | 8181 | 操作 Iceberg 表：Namespace、Table |
| Health | `/q/health` | 8182 | 健康检查 |

---

## 0. 获取 Token（几乎所有 API 的前置条件）

```bash
TOKEN=$(curl -s http://localhost:8181/api/catalog/v1/oauth/tokens \
  -d 'grant_type=client_credentials&scope=PRINCIPAL_ROLE:ALL&client_id=root&client_secret=s3cr3t' \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")
```

Token 有效期：3600 秒（1 小时）

---

## 1. Management API — Catalog 管理

### 1.1 列出所有 Catalog

```bash
curl -s http://localhost:8181/api/management/v1/catalogs \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool
```

响应：
```json
{
  "catalogs": [
    {
      "type": "INTERNAL",
      "name": "demo_catalog",
      "properties": {
        "default-base-location": "s3://iceberg-warehouse/demo/"
      },
      "storageConfigInfo": {
        "storageType": "S3",
        "pathStyleAccess": true,
        "allowedLocations": ["s3://iceberg-warehouse/demo/"]
      }
    }
  ]
}
```

### 1.2 查看单个 Catalog

```bash
curl -s http://localhost:8181/api/management/v1/catalogs/demo_catalog \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool
```

### 1.3 创建 Catalog

```bash
curl -s -X POST http://localhost:8181/api/management/v1/catalogs \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "my_catalog",
    "type": "INTERNAL",
    "properties": {
      "default-base-location": "s3://bucket/path/"
    },
    "storageConfigInfo": {
      "storageType": "S3",
      "pathStyleAccess": true,
      "allowedLocations": ["s3://bucket/path/"]
    }
  }' | python3 -m json.tool
```

字段说明：
- `name`：Catalog 名称（唯一标识）
- `type`：`INTERNAL`（Polaris 管理元数据）或 `EXTERNAL`（外部系统管理）
- `properties.default-base-location`：Iceberg 表数据的默认 S3 路径
- `storageConfigInfo.storageType`：`S3`、`GCS`、`AZURE` 或 `FILE`
- `storageConfigInfo.pathStyleAccess`：MinIO 必须设为 `true`
- `storageConfigInfo.allowedLocations`：允许写入的 S3 路径白名单

### 1.4 删除 Catalog

```bash
curl -s -X DELETE http://localhost:8181/api/management/v1/catalogs/my_catalog \
  -H "Authorization: Bearer $TOKEN"
```

---

## 2. Management API — Principal（用户）管理

### 2.1 列出所有 Principal

```bash
curl -s http://localhost:8181/api/management/v1/principals \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool
```

响应：
```json
{
  "principals": [
    {
      "name": "root",
      "clientId": "root",
      "properties": {},
      "createTimestamp": 1786203088778,
      "entityVersion": 1
    },
    {
      "name": "spark_user",
      "clientId": "7e87c3881e929a9d",
      "properties": {},
      "createTimestamp": 1786203139459,
      "entityVersion": 1
    }
  ]
}
```

### 2.2 查看单个 Principal

```bash
curl -s http://localhost:8181/api/management/v1/principals/root \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool
```

### 2.3 创建 Principal（服务账号）

```bash
curl -s -X POST http://localhost:8181/api/management/v1/principals \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"my_user","type":"service"}' | python3 -m json.tool
```

响应：
```json
{
  "principal": {
    "name": "my_user",
    "clientId": "abc123...",
    "createTimestamp": 1786203029028,
    "entityVersion": 1
  },
  "credentials": {
    "clientId": "abc123...",
    "clientSecret": "xyz789..."
  }
}
```

**注意：`clientSecret` 只在创建时返回一次，之后无法查看。**

### 2.4 删除 Principal

```bash
curl -s -X DELETE http://localhost:8181/api/management/v1/principals/my_user \
  -H "Authorization: Bearer $TOKEN"
```

---

## 3. Management API — Principal Role 管理

### 3.1 列出所有 Principal Role

```bash
curl -s http://localhost:8181/api/management/v1/principal-roles \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool
```

### 3.2 创建 Principal Role

```bash
curl -s -X POST http://localhost:8181/api/management/v1/principal-roles \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"my_role"}' | python3 -m json.tool
```

### 3.3 查看 Principal Role 的详情

```bash
curl -s http://localhost:8181/api/management/v1/principal-roles/service_admin \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool
```

### 3.4 查看某 Principal Role 在某 Catalog 上关联了哪些 Catalog Role

```bash
curl -s http://localhost:8181/api/management/v1/principal-roles/service_admin/catalog-roles/demo_catalog \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool
```

### 3.5 将 Catalog Role 分配给 Principal Role

```bash
curl -s -X PUT \
  http://localhost:8181/api/management/v1/principal-roles/my_role/catalog-roles/demo_catalog \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"data_access"}'
```

### 3.6 删除 Principal Role

```bash
curl -s -X DELETE http://localhost:8181/api/management/v1/principal-roles/my_role \
  -H "Authorization: Bearer $TOKEN"
```

---

## 4. Management API — Catalog Role & Grant（权限）管理

### 4.1 列出某 Catalog 上的所有 Catalog Role

```bash
curl -s http://localhost:8181/api/management/v1/catalogs/demo_catalog/catalog-roles \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool
```

### 4.2 查看某 Catalog Role 拥有的权限（Grant）

```bash
curl -s http://localhost:8181/api/management/v1/catalogs/demo_catalog/catalog-roles/catalog_admin/grants \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool
```

响应示例：
```json
{
  "grants": [
    {"privilege": "CATALOG_MANAGE_ACCESS", "type": "catalog"},
    {"privilege": "CATALOG_MANAGE_METADATA", "type": "catalog"}
  ]
}
```

### 4.3 创建 Catalog Role

```bash
curl -s -X POST \
  http://localhost:8181/api/management/v1/catalogs/demo_catalog/catalog-roles \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"content_admin"}' | python3 -m json.tool
```

### 4.4 给 Catalog Role 添加权限（Grant）

**重要：每个 Grant 必须单独 PUT，body 格式为 `{"type":"catalog","privilege":"XXX"}`**

```bash
# 添加 CATALOG_MANAGE_CONTENT 权限
curl -s -X PUT \
  http://localhost:8181/api/management/v1/catalogs/demo_catalog/catalog-roles/content_admin/grants \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"type":"catalog","privilege":"CATALOG_MANAGE_CONTENT"}'
```

可用的 Grant 类型：

| Grant | 说明 |
|-------|------|
| `CATALOG_MANAGE_ACCESS` | 管理访问权限 |
| `CATALOG_MANAGE_METADATA` | 管理元数据 |
| `CATALOG_MANAGE_CONTENT` | 管理表内容（建表/写数据/删表） |
| `CATALOG_MANAGE_GRANTS` | 管理权限本身（超级管理员） |

### 4.5 删除 Catalog Role

```bash
curl -s -X DELETE \
  http://localhost:8181/api/management/v1/catalogs/demo_catalog/catalog-roles/content_admin \
  -H "Authorization: Bearer $TOKEN"
```

---

## 5. Iceberg REST Catalog API — Config

```bash
curl -s "http://localhost:8181/api/catalog/v1/config?warehouse=demo_catalog" \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool
```

响应示例：
```json
{
  "defaults": {
    "default-base-location": "s3://iceberg-warehouse/demo/"
  },
  "overrides": {
    "namespace-separator": "%1F",
    "prefix": "demo_catalog"
  },
  "endpoints": [
    "GET /v1/{prefix}/namespaces",
    "POST /v1/{prefix}/namespaces",
    "GET /v1/{prefix}/namespaces/{namespace}",
    "DELETE /v1/{prefix}/namespaces/{namespace}",
    "POST /v1/{prefix}/namespaces/{namespace}/properties",
    "GET /v1/{prefix}/namespaces/{namespace}/tables",
    "POST /v1/{prefix}/namespaces/{namespace}/tables",
    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics"
  ]
}
```

---

## 6. Iceberg REST Catalog API — Namespace 操作

### 6.1 列出所有 Namespace

```bash
curl -s http://localhost:8181/api/catalog/v1/demo_catalog/namespaces \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool
```

### 6.2 创建 Namespace

```bash
curl -s -X POST http://localhost:8181/api/catalog/v1/demo_catalog/namespaces \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"namespace":["my_db"],"properties":{"owner":"me"}}' | python3 -m json.tool
```

### 6.3 查看 Namespace 详情

```bash
curl -s http://localhost:8181/api/catalog/v1/demo_catalog/namespaces/my_db \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool
```

### 6.4 更新 Namespace 属性

```bash
curl -s -X POST http://localhost:8181/api/catalog/v1/demo_catalog/namespaces/my_db/properties \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"removals":[],"updates":{"description":"my first database"}}' | python3 -m json.tool
```

### 6.5 删除 Namespace（必须为空，没有表）

```bash
curl -s -X DELETE http://localhost:8181/api/catalog/v1/demo_catalog/namespaces/my_db \
  -H "Authorization: Bearer $TOKEN"
```

---

## 7. Iceberg REST Catalog API — Table 操作

### 7.1 列出 Namespace 下的所有表

```bash
curl -s http://localhost:8181/api/catalog/v1/demo_catalog/namespaces/my_db/tables \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool
```

### 7.2 创建 Iceberg 表

**这是最复杂的请求，定义表的完整结构：schema + partition + sort order。**

```bash
curl -s -X POST http://localhost:8181/api/catalog/v1/demo_catalog/namespaces/my_db/tables \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "name":"orders",
    "schema":{
      "type":"struct","schema-id":0,
      "fields":[
        {"id":1,"name":"id","type":"int","required":false},
        {"id":2,"name":"product","type":"string","required":false},
        {"id":3,"name":"amount","type":"double","required":false},
        {"id":4,"name":"order_time","type":"timestamp","required":false}
      ],
      "identifier-field-ids":[]
    },
    "partition-spec":{
      "spec-id":0,
      "fields":[{"source-id":4,"field-id":1000,"transform":"day","name":"order_date"}]
    },
    "write-order":{
      "order-id":0,
      "fields":[{"source-id":1,"direction":"asc"}]
    },
    "stage-create":false,
    "properties":{"write.format.default":"parquet"}
  }' | python3 -m json.tool
```

字段说明：
- `name`：表名
- `schema.type`：固定为 `"struct"`
- `schema.schema-id`：初始为 `0`
- `schema.fields[].id`：列 ID，从 1 开始递增，不可重复
- `schema.fields[].type`：`int`/`long`/`float`/`double`/`string`/`boolean`/`decimal`/`timestamp`/`date`/`binary`/`list`/`map`/`struct`
- `schema.identifier-field-ids`：主键列 ID 列表（如 `[1]`）
- `partition-spec.spec-id`：初始为 `0`
- `partition-spec.fields[].transform`：`identity`/`year`/`month`/`day`/`hour`/`bucket[N]`/`truncate[W]`
- `partition-spec.fields[].source-id`：对应 schema 中的列 ID
- `write-order.order-id`：初始为 `0`
- `write-order.fields[].direction`：`asc` 或 `desc`
- `stage-create`：是否分阶段创建（通常 `false`）

响应示例：
```json
{
  "metadata-location": "s3://iceberg-warehouse/demo/my_db/orders/metadata/00000-xxx.metadata.json",
  "metadata": {
    "format-version": 2,
    "table-uuid": "d80a973a-7138-4d94-a0ad-738bfd93b0e3",
    "location": "s3://iceberg-warehouse/demo/my_db/orders",
    "current-schema-id": 0,
    "schemas": [{"type":"struct","schema-id":0,"fields":[...]}],
    "default-spec-id": 0,
    "partition-specs": [{"spec-id":0,"fields":[{"source-id":4,"field-id":1000,"transform":"day","name":"order_date"}]}],
    "default-sort-order-id": 0,
    "sort-orders": [{"order-id":0,"fields":[{"source-id":1,"direction":"asc"}]}],
    "current-snapshot-id": -1,
    "snapshots": [],
    "refs": {}
  }
}
```

**重要：Table body 格式要点（容易出错的地方）：**
- `partition-spec` 是对象 `{"spec-id":0,"fields":[...]}`，不是数组
- `write-order` 是对象 `{"order-id":0,"fields":[...]}`，不是数组
- `schema` 需要 `"identifier-field-ids":[]` 字段
- 需要 `"stage-create":false`

### 7.3 加载表元数据

```bash
curl -s http://localhost:8181/api/catalog/v1/demo_catalog/namespaces/my_db/tables/orders \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool
```

### 7.4 删除表

```bash
curl -s -X DELETE http://localhost:8181/api/catalog/v1/demo_catalog/namespaces/my_db/tables/orders \
  -H "Authorization: Bearer $TOKEN" -w "\nHTTP: %{http_code}\n"
```

返回 HTTP 204 表示删除成功。

---

## RBAC 权限模型

```
Principal (用户/服务账号)
    │
    ├── Principal Role (角色集合)
    │       │
    │       └── Catalog Role (catalog 级角色)
    │               │
    │               └── Grant (具体权限：CATALOG_MANAGE_xxx)
    │
    └── 一个 Principal 可以有多个 Principal Role
        一个 Principal Role 可以有多个 Catalog Role（跨 Catalog）
        一个 Catalog Role 可以有多个 Grant
```

### 完整 RBAC 配置示例

```bash
# 1. 创建 Principal Role
curl -s -X POST http://localhost:8181/api/management/v1/principal-roles \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"data_engineer"}'

# 2. 创建 Catalog Role
curl -s -X POST \
  http://localhost:8181/api/management/v1/catalogs/demo_catalog/catalog-roles \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"data_access"}'

# 3. 给 Catalog Role 添加权限
for priv in CATALOG_MANAGE_CONTENT CATALOG_MANAGE_ACCESS CATALOG_MANAGE_METADATA; do
  curl -s -X PUT \
    "http://localhost:8181/api/management/v1/catalogs/demo_catalog/catalog-roles/data_access/grants" \
    -H "Authorization: Bearer $TOKEN" \
    -H "Content-Type: application/json" \
    -d "{\"type\":\"catalog\",\"privilege\":\"$priv\"}" > /dev/null
done

# 4. Catalog Role → Principal Role
curl -s -X PUT \
  "http://localhost:8181/api/management/v1/principal-roles/data_engineer/catalog-roles/demo_catalog" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"data_access"}'

# 5. 创建 Principal 并分配 Principal Role
RESP=$(curl -s -X POST http://localhost:8181/api/management/v1/principals \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"spark_user","type":"service"}')

# 6. Principal Role → Principal
curl -s -X PUT \
  "http://localhost:8181/api/management/v1/principals/spark_user/principal-roles" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"data_engineer"}'
```

### Grant 添加的正确格式

**关键发现：PUT grants 的 body 是单个 grant 对象，不是数组！**

错误格式（HTTP 400）：
```json
{"grants":[{"type":"catalog","privilege":"CATALOG_MANAGE_CONTENT"}]}
```

正确格式（HTTP 201）：
```json
{"type":"catalog","privilege":"CATALOG_MANAGE_CONTENT"}
```

每个 grant 需要单独 PUT 一次，不支持批量添加。
