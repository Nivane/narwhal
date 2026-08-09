# Iceberg Catalog 选型指南

## 一、Iceberg Catalog 是什么？

**Catalog** 是 Iceberg 表格式的**元数据管理中心**，负责：

1. **存储表的当前元数据文件指针**（`metadata.json` 的位置）
2. **提供表的原子性重命名、创建、删除操作**
3. **为计算引擎（Spark、Flink、Trino）提供统一的表发现入口**

Iceberg 本身只定义表格式（数据文件 + 元数据文件 + 快照），**Catalog 才是让 Iceberg 在数据湖中可被发现、可管理的关键组件**。没有 Catalog，引擎不知道去哪找表。

---

## 二、六大 Catalog 对比

| Catalog | 维护方 | 通用度 | 定位 |
|---------|--------|--------|------|
| **Apache Polaris** | Snowflake（Apache 孵化） | ⭐⭐⭐⭐⭐ | 开源、厂商中立、支持 Iceberg 和 Delta，Google 已选用 |
| **Hive Metastore (HMS)** | Apache | ⭐⭐⭐⭐ | 老牌通用，几乎所有引擎都支持，但笨重、面向 Hive |
| **AWS Glue** | AWS | ⭐⭐⭐⭐ | AWS 全家桶首选，EMR/Athena/Redshift Spectrum 原生集成 |
| **Nessie** | Dremio（Project Nessie） | ⭐⭐⭐½ | Git-like 分支语义，适合多版本数据管理 |
| **REST Catalog** | Apache（社区协议） | ⭐⭐⭐⭐ | **开放协议**，只要能实现 REST API 就能对接，未来趋势 |
| **Unity Catalog** | Databricks | ⭐⭐⭐ | Databricks 全家桶专属，商业产品，绑定生态 |
| **HadoopCatalog** | Apache | ⭐⭐ | 仅文件系统，无元数据服务，轻量但功能弱 |

---

## 三、大厂/企业实际选择

### Meta（Facebook）
- Catalog：**Hive Metastore**
- 背景：Meta 是 Hive 的发明者，数据基础设施深绑 Hive 生态
- 规模：全球最大 HMS 集群之一，存有上百万张表

### Netflix（Iceberg 诞生地）
- Catalog：**Hive Metastore** → 逐步探索 **Nessie / REST**
- 背景：Netflix 工程师创建了 Iceberg，早期用 HMS 做默认 Catalog
- 趋势：内部在探索 Git-like 版本管理（Nessie 思想）

### Apple
- Catalog：**Hive Metastore**（历史存量）+ **AWS Glue**（AWS 上）
- 场景：数据湖在 S3 上，用 Glue 做元数据管理；部分自建集群走 HMS

### AWS 官方
- Catalog：**AWS Glue**（自家产品）
- 深度绑定：EMR、Athena、Redshift Spectrum、Lake Formation 全链对接 Glue
- 优势：Serverless、免运维，按请求量计费

### Google Cloud
- Catalog：**Apache Polaris**（2025 年 Google 宣布选用 Polaris 作为 BigQuery Iceberg 的官方 Catalog）
- 这是非常关键的信号：Google 不做自家 Catalog，而是选择开源中立的 Polaris
- 配置：BigLake 下 Polaris + BigQuery Omni

### Databricks
- Catalog：**Unity Catalog**（自家商业产品）
- 深度绑定 Spark/Databricks 生态，商业收费
- 支持 Delta Lake + Iceberg 双表格式

### 字节跳动
- Catalog：自研 **Metastore（基于 HMS 改造）** + 内部自研元数据服务
- 规模：每日 PB 级数据写入，自研满足极致性能需求

### 腾讯
- Catalog：**腾讯云 DLC（Data Lake Compute）自建 Catalog**，底层兼容 HMS 协议
- 产品：Oceanus(Flink) + EMR + DLC 统一走腾讯云 Catalog

### 阿里云
- Catalog：**阿里云 DLF（Data Lake Formation）**，兼容 HMS 协议
- 产品：MaxCompute、EMR、Flink 全托管对接 DLF

### 网易
- Catalog：**Hive Metastore** 为主，部分场景用 HadoopCatalog

---

## 四、通用程度 & 优先级排行榜

```
                通用性    厂商中性   社区活跃度    推荐优先级
┌──────────────────────────────────────────────────────────┐
│ Polaris        ★★★★★    ★★★★★      超高        🥇 第一梯队 │
│ REST Catalog   ★★★★★    ★★★★★      很高        🥇 第一梯队 │
│ Hive Metastore ★★★★☆    ★★★★☆      高          🥈 第二梯队 │
│ AWS Glue       ★★★☆☆    ★☆☆☆☆      高 (AWS)    🥈 第二梯队 │
│ Nessie         ★★★☆☆    ★★★★☆      增长中      🥉 第三梯队 │
│ Unity Catalog  ★★☆☆☆    ★☆☆☆☆      高 (DB)     🥉        │
│ HadoopCatalog  ★★☆☆☆    ★★★★★      下降        ❌ 不推荐   │
└──────────────────────────────────────────────────────────┘
```

### 🥇 Polaris + REST Catalog — 未来标准

- REST Catalog 是 Iceberg 社区定义的**开放协议规范**，只要实现 REST API 就能对接
- Polaris 是 Google、Snowflake 背书的高质量开源实现
- 主流引擎（Spark 3.5+、Flink 1.19+、Trino 438+）已原生支持 REST Catalog
- **趋势判断：REST Catalog 会逐步成为 Iceberg 的默认 Catalog 标准，就像 MySQL JDBC 之于关系数据库**

### 🥈 Hive Metastore — 存量最大，最稳

- 过去十年数据湖的事实标准，几乎所有引擎都支持
- 缺点：笨重（需要完整 Hive 依赖），面向 Hive 表设计，锁机制不够精细
- 如果你的公司已有 Hive 生态，HMS 是最稳妥的入门选择

### 🥈 AWS Glue — AWS 生态首选

- 如果你全在 AWS 上，Glue 免运维、Serverless、API 友好
- 跨云场景不能用 Glue（锁定在 AWS）

### 🥉 其他 — 特定场景

- Nessie：需要 Git 分支管理、多版本并发编辑的数据团队
- Unity Catalog：Databricks 重度用户
- HadoopCatalog：仅测试/小规模使用

---

## 五、2024-2026 年趋势

```
2020-2023: HMS 一统天下 →
2024-2026: REST Catalog 协议成为社区共识 →
2026+:     Polaris 成为事实标准（Google 已选型）
```

**结论：如果你今天启动一个 Iceberg 项目，首选 REST Catalog 协议实现（Polaris 或自建 REST 服务），HMS 作为兼容备选。** Google Cloud 选择 Polaris 已充分说明大厂的判断 —— 开源、厂商中立、轻量的 Catalog 才是未来。

---

## 六、支持 REST Catalog 的开源实现（按中立程度排序）

### 完全中立（Apache 治理，无任何商业公司控制）

| 实现 | 说明 |
|------|------|
| **Apache Polaris** | Apache 孵化中，Google 选型，社区最活跃，推荐首选 |
| **Gravitino** | Apache 孵化中，多联邦管理（不只 Iceberg，还管 Hive/MySQL/Kafka），适合大平台 |
| **Lakekeeper** | 纯社区开源，Rust 原生，最轻量，K8s 友好 |

### 偏向中立（某公司主导但 Apache 2.0 开源）

| 实现 | 说明 |
|------|------|
| **OSS Unity Catalog** | Databricks 开源版，社区较窄 |
| **Project Nessie** | Dremio 主导，Git 分支是独有亮点 |

### 平台绑定

| 实现 | 厂商 |
|------|------|
| AWS Glue | AWS |
| Snowflake Horizon Catalog | Snowflake |
| Databricks Unity Catalog（商业版） | Databricks |
| BigLake Metastore | Google Cloud |
| DLF | 阿里云 |
