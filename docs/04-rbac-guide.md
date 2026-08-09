# Polaris RBAC 权限模型详解

## 权限模型层次

```
┌────────────────────────────────────────────┐
│                  Grant                      │  ← 最小权限单元
│  CATALOG_MANAGE_CONTENT                    │
│  CATALOG_MANAGE_ACCESS                     │
│  CATALOG_MANAGE_METADATA                   │
│  CATALOG_MANAGE_GRANTS                     │
└────────────┬───────────────────────────────┘
             │ belongs to
             ▼
┌────────────────────────────────────────────┐
│              Catalog Role                   │  ← 某 Catalog 上的权限集合
│  catalog_admin, data_access, ...           │
└────────────┬───────────────────────────────┘
             │ assigned to
             ▼
┌────────────────────────────────────────────┐
│             Principal Role                  │  ← 跨 Catalog 的角色
│  service_admin, data_engineer, ...         │
└────────────┬───────────────────────────────┘
             │ assigned to
             ▼
┌────────────────────────────────────────────┐
│               Principal                     │  ← 用户/服务账号
│  root, spark_user, trino_service, ...      │
└────────────────────────────────────────────┘
```

---

## 各组件详解

### Grant（权限）

最细粒度的操作许可，目前支持的 Grant 类型：

| Grant | 能做什么 |
|-------|---------|
| `CATALOG_MANAGE_CONTENT` | 建表、删表、写数据、读数据 — **最常用** |
| `CATALOG_MANAGE_ACCESS` | 管理访问控制（谁能访问这个 Catalog） |
| `CATALOG_MANAGE_METADATA` | 修改表 schema、分区策略、属性 |
| `CATALOG_MANAGE_GRANTS` | 管理 Catalog Role 的权限分配 — **超级管理** |

### Catalog Role

定义在某个具体 Catalog 上的权限组合。例如：
- `demo_catalog` 上创建 `data_access` 角色，赋予 `CATALOG_MANAGE_CONTENT`
- `prod_catalog` 上创建 `read_only` 角色，不赋予任何写权限

### Principal Role

跨 Catalog 的角色容器。一个 Principal Role 可以关联多个 Catalog 的 Catalog Role：
- `data_engineer` Principal Role
  - 在 `demo_catalog` 上有 `data_access` Catalog Role（可读写）
  - 在 `prod_catalog` 上有 `read_only` Catalog Role（只读）

### Principal

访问 Polaris 的身份主体，分为两类：
- **Service Principal**：Spark、Flink、Trino 等计算引擎
- **User Principal**：人类用户

每个 Principal 创建时自动获得 `clientId` 和 `clientSecret`，用于 OAuth2 认证。

---

## 实际案例：本项目的完整 RBAC 配置

### 用户和角色关系

```
root (bootstrap 自动创建)
├── Principal Role: service_admin
│   ├── demo_catalog → catalog_admin (CATALOG_MANAGE_ACCESS, CATALOG_MANAGE_METADATA)
│   └── demo_catalog → data_access (CATALOG_MANAGE_CONTENT, CATALOG_MANAGE_ACCESS, CATALOG_MANAGE_METADATA)
│
spark_user (手动创建)
└── Principal Role: data_engineer
    └── demo_catalog → data_access (CATALOG_MANAGE_CONTENT, CATALOG_MANAGE_ACCESS, CATALOG_MANAGE_METADATA)
```

### root 的初始状态

Bootstrap 后，root 只有 `service_admin` Principal Role，它默认关联 `catalog_admin` Catalog Role。

`catalog_admin` 默认只有：
- `CATALOG_MANAGE_ACCESS`
- `CATALOG_MANAGE_METADATA`

**缺少 `CATALOG_MANAGE_CONTENT`**，所以 root 无法建表！

错误信息：
```
ForbiddenException: Principal 'root' with activated PrincipalRoles '[service_admin]'
and activated grants via '[service_admin, catalog_admin]'
is not authorized for op CREATE_TABLE_DIRECT_WITH_WRITE_DELEGATION
```

### 解决方案：给 root 添加内容权限

有两种方式：

**方式 A：给 service_admin 分配额外的 Catalog Role**
```bash
# 1. 创建带 CATALOG_MANAGE_CONTENT 的 Catalog Role
curl -X POST .../catalogs/demo_catalog/catalog-roles -d '{"name":"data_access"}'

# 2. 添加权限
curl -X PUT .../catalogs/demo_catalog/catalog-roles/data_access/grants \
  -d '{"type":"catalog","privilege":"CATALOG_MANAGE_CONTENT"}'

# 3. 分配给 service_admin
curl -X PUT .../principal-roles/service_admin/catalog-roles/demo_catalog \
  -d '{"name":"data_access"}'
```

**方式 B：直接给 catalog_admin 添加 CATALOG_MANAGE_CONTENT**

理论上可行，但 catalog_admin 是 bootstrap 自动创建的，修改它可能影响 Polaris 内部逻辑。推荐方式 A — 创建专用的 `data_access` Catalog Role。

### 创建专用数据操作 Principal

```bash
# 完整的 RBAC 创建流程
TOKEN=$(获取 root token)

# 1. Principal Role
curl -X POST .../principal-roles -d '{"name":"data_engineer"}'

# 2. Catalog Role  
curl -X POST .../catalogs/demo_catalog/catalog-roles -d '{"name":"data_access"}'

# 3. Grants
for priv in CATALOG_MANAGE_CONTENT CATALOG_MANAGE_ACCESS CATALOG_MANAGE_METADATA; do
  curl -X PUT .../catalogs/demo_catalog/catalog-roles/data_access/grants \
    -d "{\"type\":\"catalog\",\"privilege\":\"$priv\"}"
done

# 4. Catalog Role → Principal Role
curl -X PUT .../principal-roles/data_engineer/catalog-roles/demo_catalog \
  -d '{"name":"data_access"}'

# 5. 创建 Principal（会返回 clientId + clientSecret）
curl -X POST .../principals -d '{"name":"spark_user","type":"service"}'

# 6. Principal Role → Principal
curl -X PUT .../principals/spark_user/principal-roles \
  -d '{"name":"data_engineer"}'
```

---

## Grant API 的正确格式（关键发现）

### 这个过程中最重要的踩坑教训：

**PUT grants 的 body 格式不是数组，是单个对象！**

错误（HTTP 400）：
```json
{
  "grants": [
    {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"},
    {"type": "catalog", "privilege": "CATALOG_MANAGE_ACCESS"}
  ]
}
```

错误（HTTP 400）：
```json
[
  {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}
]
```

正确（HTTP 201）：
```json
{"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}
```

**每个 grant 需要单独 PUT 一次。** 不支持的 Grant 类型会返回 HTTP 400。

---

## 权限验证方法

```bash
# 用某个 Principal 的凭证获取 token
curl -s http://localhost:8181/api/catalog/v1/oauth/tokens \
  -d "grant_type=client_credentials&scope=PRINCIPAL_ROLE:ALL&client_id=<CLIENT_ID>&client_secret=<CLIENT_SECRET>"

# 用该 token 尝试操作，看是否返回 403 Forbidden
curl -s -X POST .../tables -H "Authorization: Bearer <USER_TOKEN>" ...
```
