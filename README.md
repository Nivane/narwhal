# Narwhal

🐋 数据湖多引擎实战实验室 — Iceberg + Polaris + MinIO 之上，对比六大引擎

## 定位

Narwhal 在单机上搭建完整的 Iceberg 数据湖环境，并在此之上运行 **Spark、Ray、Daft、Arrow、Lance** 六大引擎的实战对比。每个引擎都编写了它独有、其他引擎做不了的代码示例。

```
                      ┌─────────────────────────────────────┐
                      │           计算引擎层                  │
                      │  Spark    Ray    Daft               │
                      │  (SQL)   (ML)   (Rust)              │
                      │        ↗  ↖  ↗  ↖                   │
                      │  Arrow (内存列式)  Lance (磁盘列式)   │
                      └──────┬──────────────────┬───────────┘
                             │ 元数据 (REST)      │ 数据 (S3)
                             ▼                  ▼
                      ┌──────────────┐   ┌──────────────┐
                      │   Polaris     │   │    MinIO      │
                      │  表名→文件路径 │   │  parquet 文件  │
                      │  RBAC 权限    │   │  metadata.json│
                      └──────────────┘   └──────────────┘
```

## Quick Start

```bash
git clone <repo> && cd narwhal

# 一键启动
make all               # 启动服务 → 安装依赖 → RBAC → 验证

# 或分步操作
make start             # 启动 MinIO + Polaris
make install           # uv sync --extra all
make rbac              # 初始化 RBAC
make verify            # 核心验证

# 引擎对比
make spark             # Spark: SQL 窗口/流/ML
make ray               # Ray: Actor/ML/DAG
make daft              # Daft: 惰性/Rust/交互式
make arrow             # Arrow: Compute/Flight/IPC
make lance             # Lance: 列索引/向量/upsert
```

## 引擎能力矩阵

| 能力 | Spark | Ray | Daft | Arrow | Lance |
|------|:---:|:---:|:---:|:---:|:---:|
| **SQL 窗口函数** (ROW/RANK/LAG) | ✅ | ❌ | ❌ | ❌ | ❌ |
| **多表 JOIN + CTE** | ✅ | ❌ | ⚠️ | ❌ | ❌ |
| **Structured Streaming** | ✅ | ❌ | ❌ | ❌ | ❌ |
| **ML Pipeline** (SQL→特征→训练) | ✅ | ⚠️ | ❌ | ❌ | ❌ |
| **Actor 有状态对象** | ❌ | ✅ | ❌ | ❌ | ❌ |
| **自定义 ML 训练循环** | ❌ | ✅ | ❌ | ❌ | ❌ |
| **DAG 显式编排** | ❌ | ✅ | ❌ | ❌ | ❌ |
| **惰性执行 + EXPLAIN** | ❌ | ❌ | ✅ | ❌ | ❌ |
| **Rust 引擎** (无 JVM) | ❌ | ❌ | ✅ | ❌ | ❌ |
| **图片 DataFrame** | ❌ | ❌ | ✅ | ❌ | ❌ |
| **C++ Compute** (GIL-free) | ❌ | ❌ | ❌ | ✅ | ❌ |
| **Flight RPC** | ❌ | ❌ | ❌ | ✅ | ❌ |
| **IPC 零拷贝** | ❌ | ❌ | ❌ | ✅ | ❌ |
| **列级随机访问** | ❌ | ❌ | ❌ | ❌ | ✅ |
| **内置向量搜索** | ❌ | ❌ | ❌ | ❌ | ✅ |
| **行级 upsert** | ❌ | ❌ | ❌ | ❌ | ✅ |
| **版本化数据集** | ❌ | ❌ | ❌ | ❌ | ✅ |

## 服务端点

| 服务 | 端口 | 用途 | 凭证 |
|------|------|------|------|
| Polaris REST API | `:8181` | Iceberg REST Catalog 协议 | root / s3cr3t |
| Polaris Mgmt | `:8182` | Health `/q/health` + RBAC 管理 | — |
| MinIO S3 API | `:9000` | 数据文件读写 | minioadmin / minioadmin |
| MinIO Console | `:9001` | Web UI 浏览文件 | minioadmin / minioadmin |

> **注意：** Iceberg 不是独立服务，不监听任何端口。它是协议 + 文件格式。REST Catalog 协议由 Polaris `:8181` 提供，数据文件直接存在 MinIO `:9000`。

## 项目结构

```
narwhal/
├── pyproject.toml         ← uv 项目管理 (含构建配置)
├── docker-compose.yml      ← MinIO + Polaris 服务编排
├── Makefile                ← 统一命令入口
├── README.md
│
├── narwhal/                ← 共享 Python 包
│   ├── __init__.py         ← from narwhal import get_catalog
│   ├── config.py           ← Polaris/MinIO 配置常量
│   └── catalog.py          ← catalog 连接单例 + S3 filesystem
│
├── verify/                 ← 验证脚本
│   ├── verify.py           ← 核心: 建表→写→查→快照
│   └── explore_api.py      ← 35 个 Polaris API 遍历
│
├── engines/               ← 引擎对比示例
│   ├── spark_unique.py     ← ANSI SQL / JOIN / Streaming / ML
│   ├── ray_unique.py       ← Actor / 分布式训练 / DAG
│   ├── daft_unique.py      ← 惰性优化 / Rust / 交互式
│   ├── daft_multimodal.py  ← 图片 DataFrame / 联合过滤 / Tensor
│   ├── arrow_unique.py     ← C++ Compute / Flight RPC / IPC
│   └── lance_unique.py     ← 列索引 / 向量搜索 / upsert / 版本
│
├── scripts/                ← Shell 脚本
│   ├── setup.sh            ← Docker 内: bucket + catalog 初始化
│   ├── init_rbac.sh        ← Host 侧: RBAC 角色权限初始化
│   └── start.sh            ← 一键: 启动→安装→验证 (兼容旧入口)
│
└── docs/                   ← 12 篇专题文档
    ├── 00-data-lake-architecture.md      ← 数据湖架构全解
    ├── 01-iceberg-catalog-guide.md       ← Catalog 选型对比
    ├── 02-polaris-setup.md               ← Polaris 搭建详解
    ├── 03-polaris-api-reference.md       ← 全部 API curl 示例
    ├── 04-rbac-guide.md                  ← RBAC 权限模型
    ├── 05-troubleshooting.md             ← 12 个踩坑记录
    ├── 06-polaris-architecture.md        ← Polaris 架构深解
    ├── 07-iceberg-internals.md           ← Iceberg 内部机制
    ├── 08-production-level-lakehouse.md  ← 生产运维
    ├── 09-lance-format-guide.md          ← Lance vs Parquet、向量搜索
    ├── 10-arrow-deep-dive.md             ← 内存布局、零拷贝、Flight
    └── 11-multi-engine-comparison.md     ← 六大引擎实测对比
```

## 在这里你可以

| 目标 | 命令 |
|------|------|
| 理解 Iceberg 表格式 | `make verify` — 观察 metadata/manifest/parquet 如何生成 |
| 对比六大引擎独有能力 | `make engines` — 依次运行全部引擎示例 |
| 学习 Polaris 全部 API | `make api` — 35 个端点，真实 HTTP 请求和响应 |
| 理解 RBAC 权限模型 | `make rbac` — 看为什么 root 会 403、如何修复 |
| 验证 Arrow 零拷贝性能 | `make arrow` — 100万行过滤 4ms |
| 体验 Lance 向量搜索 | `make lance` — 5万条 128维 Top-5 搜索 11ms |
| 处理多模态数据 | `make daft-mm` — 图片+结构化联合查询 |
| 生产级湖仓 | `docs/08-production-level-lakehouse.md` |

## 核心发现

**Polaris:**
- Polaris 只存 `metadata-location` 字符串 — 完整的 Iceberg 元数据都在 MinIO 上
- RBAC 是 Polaris 原生内置 — `catalog_admin` 默认不含 `CATALOG_MANAGE_CONTENT`，root 也建不了表

**多引擎实测:**
- Arrow C++ kernel 比 Pandas 快 5x (100 万行过滤 4ms vs 21ms)
- Lance 向量索引比暴力搜索快 80x (5 万条 128 维)
- Daft Rust 引擎 0.003s 处理 5000 行 — Spark JVM 启动就要 3-5s
- Ray Actor 可以跨批次累积状态 — Spark executor 每次任务新建

**环境:**
- PyIceberg 需通过 catalog properties 传 S3 配置，PyArrow S3FileSystem 不读 AWS 环境变量
- Iceberg 1.7.0 Spark Runtime 只有 Scala 2.13 版本，PySpark 3.5 默认 Scala 2.12
- Docker alpine/curl 的 `sh` 不支持 CRLF 行尾脚本

## 前置条件

- Docker Desktop (Apple Silicon — `apache/polaris:1.7.0` 是 ARM64)
- Python 3.11+
- [uv](https://docs.astral.sh/uv/) — `brew install uv`
- macOS / Linux / WSL2
