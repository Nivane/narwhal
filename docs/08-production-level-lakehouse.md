# Iceberg 生产运维与面试考点

本文档涵盖 Iceberg 生产环境中的常见问题、排查思路，以及面试中对应聘者能力的具体考察点。

---

## 一、综合生产问题清单

### 运维类

**expire_snapshots 没配置**
- 现象：metadata.json 几 MB，表加载变慢
- 原因：snapshot 积累过多，每次加载都要解析全部 snapshot 列表
- 方案：配置定期 `expire_snapshots`，保留最近 N 个或 N 天内的 snapshot

**orphan files 积累**
- 现象：存储膨胀，S3 账单上涨
- 原因：失败的写入、过期的 snapshot 清理后留下了 orphan 数据文件
- 方案：定期执行 `spark.actions().removeOrphanFiles()` 清理

**small files 问题**
- 现象：查询慢，S3 LIST/GET 请求过多
- 原因：流式或高频小批量写入产生大量小 parquet
- 方案：定期 `rewrite_data_files` 合并小文件；调整写入 buffer 大小

**compaction 时写入冲突**
- 现象：compaction 任务频繁 retry 或失败
- 原因：compaction 和实时写入竞争同一张表的提交
- 方案：在低峰期做 compaction；用分支（branch）隔离 compaction

### 性能类

**manifest 太多**
- 现象：scan planning 慢
- 原因：小文件太多导致 manifest 数量膨胀
- 方案：`rewrite_manifests` 合并小 manifest

**column stats 不准**
- 现象：filter 不生效，全表扫描
- 原因：parquet 的 min/max 被关闭或损坏
- 方案：检查 `write.metadata.metrics` 配置

**partition 设计不合理**
- 现象：查询不按分区过滤，或分区粒度过细
- 方案：改 partition spec + rewrite 旧数据

**S3 rate limiting**
- 现象：写入/查询偶发 429 错误
- 原因：规划命中太多文件，实际打开时 S3 限流
- 方案：增加 `open file cost` 阈值，让引擎少开文件；合并小文件

### 正确性类

**多个 engine 同时写入**
- 现象：偶尔写入失败需要重试
- 原因：OCC 冲突 — 多个 writer 基于同一个 version 提交
- 方案：OCC 自动重试；但 schema evolution 冲突需要手动协调

**time travel 后数据不对**
- 现象：查到的数据和预期不符
- 原因：snapshot 被其他人回滚了
- 方案：用 tag/branch 锁定重要 snapshot

**schema evolution 后旧 pipeline 报错**
- 现象：消费端报 schema mismatch
- 原因：删列后旧消费端期望该列存在
- 方案：先协调所有消费端升级，再执行 schema evolution

---

## 二、面试能力考察全景图

### Level 1: 使用层（会不会用）

```
├── "Iceberg 和 Hive/Delta Lake 的区别是什么？"
├── "怎么建表、查快照、回滚？"
├── "分区方式有哪些？hidden partitioning 怎么工作？"
└── "Schema evolution 支持哪些操作？add/drop/rename 有副作用吗？"
```

**期望回答要点：**
- Hive 的元数据管理和数据文件管理的耦合问题
- Iceberg 的三级元数据层次（metadata.json → manifest-list → manifest）
- hidden partitioning 的核心价值 — 用户不感知分区
- field-id 不重用，drop column 是逻辑删

### Level 2: 原理层（知不知道为什么）

```
├── "metadata.json / manifest-list / manifest / parquet 的层次关系？"
├── "乐观并发提交的具体流程？为什么选 OCC 而不是悲观锁？"
├── "schema evolution 的 field-id 为什么不复用？时间旅行场景下会发生什么？"
├── "scan planning 为什么比 Hive 快？为什么不需要分布式引擎？"
├── "current-schema-id 和 snapshot 的 schema-id 映射关系？"
├── "什么时候触发新的 snapshot？每个 snapshot 是增量还是完整视图？"
└── "metadata.json 每次写入产生新文件，旧的保留到什么时候？"
```

**期望回答要点：**
- metadata.json 是表的根，包含 schema 列表 + snapshot 列表
- manifest-list 是 snapshot → manifest 的索引
- manifest 是 data file → column stats 的索引
- OCC 不阻塞读，适合写少读多的分析场景
- scan planning 快是因为不需要 S3 LIST，文件路径都在 manifest 里
- field-id 不重用以保证时间旅行时跨 schema 版本的正确性
- 每个 snapshot 是独立的完整视图，不是增量

### Level 3: 生产层（修没修过问题）

```
├── "小文件问题怎么监控、怎么自动合并？"
├── "snapshot 过期策略怎么设计？保留多少个合适？"
├── "S3 限流怎么排查？open file cost 怎么调？"
├── "多引擎共享一张 Iceberg 表，会遇到什么问题？"
├── "怎么监控一张表的分区倾斜？"
├── "orphan files 怎么产生的？怎么清理？"
├── "compaction 策略怎么选？bin-pack vs sort？"
└── "metadata.json 膨胀到几百 MB 怎么办？"
```

**期望回答要点：**
- `rewrite_data_files` 的 bin-pack 策略（按文件大小合并）
- snapshot 过期保留最近 7 天 + 每月保留一个（按业务需要）
- S3 限流排查 → CloudWatch/审计日志 → 增加 open file cost → 合并小文件
- 多引擎共享的表，schema evolution 需要协调所有消费端
- orphan files 来自失败写入和 snapshot 过期，用 `removeOrphanFiles` 清理
- metadata.json 膨胀 → 减少 snapshot 历史保存量 + `rewrite_manifests`

### Level 4: 设计层（会不会做架构决策）

```
├── "为什么选 Iceberg 而不是 Delta Lake？tradeoff 是什么？"
├── "Catalog 选 Polaris 还是 Glue？tradeoff 是什么？"
├── "流批一体怎么设计？Flink 写入 Iceberg 的 checkpoint 和 snapshot 怎么对应？"
├── "跨云数据湖的 Iceberg 怎么设计？Catalog 怎么联邦？"
├── "一张表存了几 PB，分区策略怎么设计？多级分区还是 bucket？"
└── "Iceberg 的 delete/update 最终一致性怎么保证？merge-into 的实现代价？"
```

**期望回答要点：**
- Iceberg vs Delta：Iceberg 的引擎生态更广（Spark/Flink/Trino/StarRocks），Delta 在 Databricks 生态最强
- Glue vs Polaris：Glue 是 AWS 托管免运维但锁定；Polaris 开源、厂商中立，适合混合云
- 流批一体：Flink checkpoint 触发 Iceberg commit；snapshot 间隔 = checkpoint 间隔
- 跨云：每个云部署独立的 Catalog 实例，或在中心云部署 Polaris 做联邦
- 多级分区（粗粒度 dt + 细粒度 bucket）可以平衡扫描宽度和文件大小

---

## 三、具体面试问题深度回答示例

### Q: "drop column 是真删还是逻辑删？为什么？"

**答：** 逻辑删。Iceberg 的 column 有不可变的 field-id，drop column 只是在当前 schema 中移除该列的定义。旧 parquet 文件里的数据还在，只是读取时该列被忽略。这是必须的设计 — 因为：
1. 旧 snapshot 需要该列的数据来做 time travel
2. 旧 parquet 文件不能原地修改（S3 对象是不可变的）
3. 保证 schema evolution 无副作用 — drop column 后可以立即重建同名列（用新的 field-id）

如果真要物理删除，需要 `rewrite_data_files` 重写所有 parquet，去掉该列。

### Q: "一个表有 100 个 snapshot 用了不同 schema，Spark 读的时候怎么选 schema？"

**答：** 每个 snapshot 记录了自己的 `schema-id`。读当前表用 `current-snapshot-id` 对应的 snapshot 的 `schema-id`。做 time travel 时用目标 snapshot 的 `schema-id`。Spark 从不用 `current-schema-id` 来决定读取 schema — 那个只是写入新数据时默认用的 schema。关键映射是 `snapshot → snapshot.schema-id → schemas[snapshot.schema-id]`。

### Q: "Hive 分区和 Iceberg 分区的根本区别？"

**答：** Hive 分区是显式的路径级概念 — `dt=2026-08-09/` 是目录名，用户写 `PARTITION(dt='2026-08-09')` 手动指定。拼写错误导致静默错误。Iceberg 分区是隐式的 metadata 驱动 — 用户写 `ts=2026-08-09 10:30:00`，引擎按 partition-spec 定义的 `transform` 自动计算分区值。用户看不到也不感知分区路径。查询时 filter 自动下推到分区层。

### Q: "回滚后还能回滚回来吗？"

**答：** 能。snapshot 是不可变链表，回滚只是改 `current-snapshot-id`。只要目标 snapshot 还在（没被 expire_snapshots 清理），就可以从当前 snapshot 再回滚到任何存在的 snapshot。但注意：回滚本身也会产生新的 metadata.json 文件，所以有操作记录。

### Q: "乐观并发和悲观锁的区别？Iceberg 为什么选乐观？"

**答：** 悲观锁在写入前先锁表，阻塞其他写入者和读者。乐观并发（OCC）不阻塞，写入者各做各的，提交时检测版本冲突。Iceberg 选 OCC 因为：
1. 数据湖是写少读多的场景 — 悲观锁白白阻塞读者
2. 分布式环境中锁管理复杂 — 需要额外的锁服务
3. S3 对象不可变 — 新文件写不冲突，只有 metadata.json 指针更新需要原子性
4. 写入失败代价低 — parquet 已经写入但提交失败的 orphan 文件定期清理即可

### Q: "Iceberg 为什么不需要分布式引擎做 scan planning？"

**答：** 两个原因：
1. 所有数据文件路径都在 manifest 里列好了 — 不需要 S3 LIST（O(n) 到目录文件数，极慢）
2. 每个 data file 的 manifest 记录包含了列级 min/max/null_count — 不做 IO 就能跳过大量文件
整个 planning 过程就是读几个小的 avro 文件（manifest-list 几百 KB，manifest 几 MB），在单个 CPU 上毫秒级完成。

### Q: "metadata.json 的原子替换怎么保证的？"

**答：** 两层保证：
1. **S3 层面**：S3 PUT 是原子操作 — 写入新 metadata.json 文件时，要么全部成功，要么全部失败。不会出现"读到一半"的情况。
2. **Catalog 层面**（Polaris）：Polaris 内部用 DB 事务（PostgreSQL）保证 `metadata_location` 指针的原子更新。配合 OCC 的 version check，确保基于旧 version 的提交被拒绝。

### Q: "min/max 过滤的边界条件 — 等值查询 `WHERE id=5000` 能跳过吗？"

**答：** 不能精确跳过，只能粗略判断。如果文件 min(id)=1，max(id)=9999，5000 在这个范围内，必须读这个文件 — 即使文件里可能并没有 id=5000 这一行。这是 min/max 过滤的局限性。要精确跳过等值查询，需要 bloom filter。Iceberg 支持 bloom filter，但默认不开启（因为额外存储开销），需要在表属性中显式启用。

---

## 四、面试官常见的递进式追问

```
Q1: "用过 Iceberg 吗？说说是怎么用的？"
    → 考察基础使用经验

Q2: "表有多大？schema evolution 做过吗？"
    → 考察规模和 schema 管理经验

Q3: (如果答了 schema evolution) "drop column 后存储有没有变小？为什么？"
    → 考察对逻辑删除 vs 物理删除的理解

Q4: "小文件怎么处理的？查过快慢吗？"
    → 考察生产问题排查能力

Q5: "manifest 和 manifest-list 的区别？哪个先读？"
    → 考察 metadata 层次理解

Q6: "写入的时候如果失败了，是怎么回滚的？"
    → 考察 OCC 机制理解

Q7: "如果有两个 spark job 同时写一张表，会冲突吗？怎么解决的？"
    → 考察并发控制和生产经验

Q8: "为什么选 Iceberg，不选 Delta Lake 或 Hudi？"
    → 考察架构决策能力

Q9: "Catalog 选的什么？Polaris 还是 Glue？为什么？"
    → 考察对 catalog 的理解

Q10: "跨云场景怎么设计？Catalog 怎么部署？"
     → 考察架构设计能力
```

大部分面试停留在 Q1-Q4，能答到 Q5-Q7 的已经是少数。Q8-Q10 是架构师级别的考察。
