# Iceberg 核心能力深度解析

本文档涵盖 Iceberg 内部工作原理：metadata 层次、snapshot 机制、Schema Evolution、Hidden Partitioning、Time Travel、Scan Planning、并发控制等。

---

## 一、metadata.json 与表的关系

### 一个 metadata.json 对应一张表

但不是"只有一个" — 每次写入产生一个新的 metadata.json，Polaris 指向最新的那个。

建表后 S3 上的实际文件：

```
s3://iceberg-warehouse/demo/demo_db/orders/
├── metadata/
│   ├── 00000-48b918d0.metadata.json   ← 建表时生成（空表，snapshot-id=-1）
│   ├── 00001-97cfed72.metadata.json   ← 第一次写数据后生成
│   └── snap-40819933128429206.avro    ← manifest-list（不是 metadata.json）
└── data/
    └── ts_day=2026-08-01/
        └── 00000-xxx.parquet
```

每次写入后，Polaris 的指针更新：

```
第一次写入后:
  Polaris → metadata/00001-97cfed72.metadata.json
  (包含 snapshot 408...，current-snapshot-id=408...)

第二次写入后:
  Polaris → metadata/00002-abc123.metadata.json
  (包含 snapshot 408... + 新 snapshot，current-snapshot-id=新值)
```

**新 metadata.json 是包含全部信息的完整文件，不是增量：**

```
00001.metadata.json:
  schemas: [v1]
  snapshots: [408]              ← 1 个快照
  current-snapshot-id: 408

00002.metadata.json:
  schemas: [v1]
  snapshots: [408, 新快照]       ← 2 个快照
  current-snapshot-id: 新快照

旧的 00001.metadata.json 还在 S3 上（可以读，对应历史版本），但 Polaris 指到了 00002。
```

---

## 二、Snapshot 机制

### snapshot 是表粒度的独立完整视图

**一个 snapshot 就是一张表在某个时刻的完整快照。** 你验证时看到的：

```json
// orders 表的 metadata.json
{
  "current-snapshot-id": 40819933128429206,
  "snapshots": [
    {
      "snapshot-id": 40819933128429206,
      "manifest-list": "s3://.../demo_db/orders/metadata/snap-xxx.avro"
    }
  ]
}
```

**这一个 snapshot 就是此刻表的完整数据。** 它的 manifest-list 里列出了这张表所有当前有效的 parquet 文件。

### 每个 snapshot 是独立的完整视图，不是增量

```
snapshot 300 (current)
  └── manifest-list-300
        ├── manifest-A  → [parquet-1, parquet-2]    ← 来自 snapshot 200，仍然有效
        ├── manifest-B  → [parquet-3]               ← 新写的
        └── manifest-C  → [parquet-4]               ← 新写的

读 snapshot 300 → 看到 4 个 parquet (完整数据)
读 snapshot 200 → 看到 2 个 parquet (那个时刻的完整数据)
```

parquet-1 和 parquet-2 同时出现在 snapshot 200 和 snapshot 300 的 manifest 里 — 不是复制，是复用。

### 具体例子

```
初始写入: INSERT 5 行
  snapshot 100 → parquet-A (5 行)

第二次写入: INSERT 3 行
  snapshot 200:
    manifest 引用 → parquet-A (5 行)  ← 还在，没动过
                   + parquet-B (3 行)  ← 新写的
  读 snapshot 200 = 8 行

DELETE 2 行:
  snapshot 300:
    manifest 引用 → parquet-C (3 行)   ← 重写了 A，删掉了 2 行
                   + parquet-B (3 行)  ← 还在
  读 snapshot 300 = 6 行
  读 snapshot 200 = 还是 8 行           ← 独立的完整视图
```

每个 snapshot 是一份独立的"数据文件清单"。manifest 文件里记录了完整的数据文件列表，不是"自上一个 snapshot 以来的变化"：

```
snapshot 200 的 manifest:
  data_files: [parquet-A, parquet-B]  ← 该时刻的全部文件

snapshot 300 的 manifest:
  data_files: [parquet-C, parquet-B]  ← 该时刻的全部文件
                                       parquet-B 两个 snapshot 共享
                                       parquet-A 只在 200 有
```

这是 Iceberg 能高效做时间旅行的基础 — 不需要"重放"全部变更，直接读目标 snapshot 的 manifest 就行。

### current-snapshot-id

**就是"当前版本号" — 一个指向最新快照的指针。**

```json
// 空表
{"current-snapshot-id": -1, "snapshots": []}  // -1 表示空表

// 写入一次
{"current-snapshot-id": 5806594651072656056, "snapshots": [
  {"snapshot-id": 5806594651072656056, "parent-snapshot-id": null}
]}

// 再写入一次
{"current-snapshot-id": 7145451343914863174, "snapshots": [
  {"snapshot-id": 5806594651072656056, "parent-snapshot-id": null},
  {"snapshot-id": 7145451343914863174, "parent-snapshot-id": 5806}
]}
```

**current-snapshot-id 只是一个 long 整数，告诉所有读者"读这个快照"。** 回滚就是把它改回旧值：

```
回滚前:  current-snapshot-id = 7145451343914863174  (最新)
回滚后:  current-snapshot-id = 5806594651072656056  (回到第一次写入后)
```

### 多张表之间完全独立

```
snapshot 100 (orders 表)  →  orders 的 parquet 文件清单
snapshot 200 (orders 表)  →  orders 的 parquet 文件清单
snapshot 50  (users 表)   →  users 的 parquet 文件清单
```

**不存在"跨表的 snapshot"。** 给 orders 写 5 行，只产生 orders 的 snapshot。

### 触发新 snapshot 的操作

**数据变更：**
| 操作 | 产生 snapshot？ |
|------|:---:|
| `INSERT INTO` | ✅ |
| `MERGE INTO` (upsert) | ✅ |
| `DELETE FROM` | ✅ |
| `UPDATE` | ✅ |
| `COPY INTO` (bulk load) | ✅ |
| `CREATE TABLE AS SELECT` | ✅ |
| `INSERT OVERWRITE` | ✅ |
| `TRUNCATE` | ✅ |

**表维护：**
| 操作 | 产生 snapshot？ |
|------|:---:|
| `expire_snapshots` | ✅ |
| `rewrite_data_files` (compaction) | ✅ |
| `rewrite_manifests` | ✅ |
| `rewrite_position_delete_files` | ✅ |
| `rollback_to_snapshot` | ✅ |
| `set_current_snapshot` | ✅ |

**Schema 变更：**
| 操作 | 产生 snapshot？ |
|------|:---:|
| `ALTER TABLE ADD/DROP/RENAME COLUMN` | ✅ |
| `ALTER TABLE SET PARTITION SPEC` | ✅ |
| `ALTER TABLE SET PROPERTIES` | ✅ |

**不产生 snapshot：**
| 操作 | 产生 snapshot？ |
|------|:---:|
| `SELECT` / `SHOW` / `DESCRIBE` | ❌ |
| 查看 snapshot 列表 | ❌ |
| 查看表属性 | ❌ |
| `FOR VERSION AS OF` (time travel 读) | ❌ |

---

## 三、Schema Evolution（模式演化）

### 实现原理

Iceberg schema evolution 的核心设计是 **schema 只增不减的 ID 体系**，每个列有唯一且不可变的 `field-id`：

```
v1 schema: {
  schema-id: 0,
  fields: [
    {id: 1, name: "id",      type: int},
    {id: 2, name: "name",    type: string},
    {id: 3, name: "amount",  type: double}
  ]
}

ALTER TABLE ADD COLUMN email string ↓

v2 schema: {
  schema-id: 1,
  fields: [
    {id: 1, name: "id",      type: int},       ← id 不变
    {id: 2, name: "name",    type: string},     ← id 不变
    {id: 3, name: "amount",  type: double},     ← id 不变
    {id: 4, name: "email",   type: string}      ← 新 id，从未用过
  ]
}

ALTER TABLE DROP COLUMN name ↓

v3 schema: {
  schema-id: 2,
  fields: [
    {id: 1, name: "id",      type: int},
    {id: 3, name: "amount",  type: double},     ← id=2 被删了，id=3 仍然有效
    {id: 4, name: "email",   type: string}
  ]
}
```

metadata.json 里的 schemas 数组记录了所有历史版本：

```json
{
  "current-schema-id": 2,        ← 当前用 v3
  "schemas": [
    {"schema-id": 0, "fields": [...]},   ← v1 (初始)
    {"schema-id": 1, "fields": [...]},   ← v2 (加了 email)
    {"schema-id": 2, "fields": [...]}    ← v3 (删了 name)
  ],
  "snapshots": [
    {"snapshot-id": 100, "schema-id": 0},  ← 快照 100 用 v1 schema
    {"snapshot-id": 200, "schema-id": 2}   ← 快照 200 用 v3 schema
  ]
}
```

**删列不是真删** — 旧 parquet 文件里还有 `name` 列，只是当前 schema 里不包含了。读取时，Iceberg 做 **schema projection**：查询只选 `id, amount`，读到 `name` 列就直接跳过。旧文件和新文件用各自的 schema 读。

**Add column 无副作用**：新列对旧 parquet 文件而言不存在，Iceberg 读旧文件时自动为 `email` 填 NULL。

**Rename：只改 name 不改 id，** 数据文件按 id 匹配，name 只是显示名。改 `amount → price`，field-id=3 不变，旧 parquet 里的 column-id=3 自动映射为新名 `price`。

### 生产中常见问题

| 问题 | 现象 | 原因 |
|------|------|------|
| **Drop column 后文件变大** | alter table 删列，存储没减少 | 删列是逻辑操作，旧 parquet 文件没被 rewrite |
| **嵌套字段 schema evolution** | struct 内的字段 add/drop 复杂 | struct 内字段也有独立 field-id，rename 容易出 bug |
| **Spark 和 Trino schema 不同步** | Spark 看到新列，Trino 看不到 | 缓存问题 — 引擎缓存了旧的 metadata.json |
| **Drop + recreation 的 column id 冲突** | drop column A → 恢复列 A，id 冲突 | id 不可复用，需要用新 id |
| **类型升级限制** | int → long 可以，int → string 不行 | Iceberg 只支持 promotion（窄→宽） |

---

## 四、Hidden Partitioning（隐藏分区）

### 实现原理

用户建表时指定 `partitioned by days(ts)`，但 Iceberg 不在 parquet 文件路径里放分区值，而是把分区转换记录在 metadata 里：

```
表定义:
  partition-spec: [{source-id: 4, field-id: 1000, transform: "day", name: "ts_day"}]

Iceberg 内部流程:
  写入:
    1. 用户写 ts=2026-08-09 10:30:00
    2. Iceberg 自动应用 transform: day(2026-08-09 10:30:00) → 2026-08-09
    3. parquet 路径: data/ts_day=2026-08-09/00000-xxx.parquet
    4. 用户不感知路径，写入时也不用手动指定分区值

  查询:
    用户: SELECT * WHERE ts >= '2026-08-09'
    Iceberg:
    1. 查 partition-spec: source-id=4 → ts 列, transform=day
    2. 把 WHERE 条件代入 transform: day(ts) >= day('2026-08-09') → ts_day >= '2026-08-09'
    3. 用 ts_day 做 partition pruning — 只扫描 ts_day=2026-08-09 和之后的目录
    4. 再对 parquet 内部做 min/max 过滤 (row group 级别的 column stats)
```

关键点：**用户不能直接设置分区值。** 和 Hive 不同 — Hive 里你写 `INSERT INTO t PARTITION(dt='2026-08-09')`，拼错 `dt` 写成了 `2026-08-08`，数据就错了。Iceberg 里你只写 `ts` 列的值，分区值由引擎自动计算。

### 生产中常见问题

| 问题 | 现象 | 原因 |
|------|------|------|
| **分区粒度过细** | 百万个小文件，查询反而慢 | `day` 或 `hour` 分区导致每个分区几个 KB |
| **分区键数据倾斜** | 热点分区 | 用 `bucket(N)` 可以解决 |
| **分区过滤不生效** | 查询很慢，scan 全表 | WHERE 条件没 hit 分区列 — 用 EXPLAIN 检查 |
| **partition evolution 的旧数据** | 改分区策略后，老数据还是用老分区 | 需要 rewrite 来重写旧数据到新分区 |

---

## 五、Partition Layout Evolution（分区布局演变）

### 实现原理

Iceberg 的 partition-spec 像 schema 一样有版本号 `spec-id`：

```json
{
  "default-spec-id": 1,
  "partition-specs": [
    {"spec-id": 0, "fields": [{"source-id":4, "transform":"month", ...}]},
    {"spec-id": 1, "fields": [{"source-id":4, "transform":"day",   ...}]}
  ]
}
```

改分区策略后：
- **新写入的数据** 按新分区（day）组织
- **旧数据** 仍按旧分区（month）存在
- **查询时** 两个分区 spec 都参与 pruning — 动态适配

要完全迁移旧数据，需要 `rewrite_data_files` 过程。

### 生产中常见问题

| 问题 | 现象 | 原因 |
|------|------|------|
| **多重 partition-spec 导致 query planning 变长** | 查询规划慢 | 每个 spec 都要算一遍 partition filter |
| **旧分区数据没 rewrite，存储膨胀** | 低效的小文件 | 改分区后没及时 rewrite |
| **不兼容的 partition transform 变更** | month → bucket 不能直接变 | 需要 rewrite 全量数据 |

---

## 六、Time Travel（时间旅行）

### 实现原理

Iceberg 的每个写入操作产生一个新 snapshot，snapshot 之间形成 parent-child 链：

```json
{
  "snapshots": [
    {"snapshot-id": 100, "parent-snapshot-id": null, "manifest-list": "s3://.../snap-100.avro", "timestamp-ms": 1720000000000},
    {"snapshot-id": 200, "parent-snapshot-id": 100,  "manifest-list": "s3://.../snap-200.avro", "timestamp-ms": 1720100000000},
    {"snapshot-id": 300, "parent-snapshot-id": 200,  "manifest-list": "s3://.../snap-300.avro", "timestamp-ms": 1720200000000}
  ],
  "current-snapshot-id": 300
}
```

时间旅行不是"数据复制" — 是 **manifest 指针的版本控制**：

```
snapshot 100 → manifest-list-100.avro → [manifest-1.avro, manifest-2.avro]
                                         → [parquet-A, parquet-B]

snapshot 200 → manifest-list-200.avro → [manifest-2.avro, manifest-3.avro]
               ↑                        ↑ manifest-2 被复用了
               新快照                      parquet-C 是新写的

snapshot 300 → manifest-list-300.avro → [manifest-3.avro, manifest-4.avro]
```

查询 `snapshot 200` 时，只读 manifest-list-200，后来 snapshot 300 的 parquet 完全不可见。

```sql
-- 用时间戳查询
SELECT * FROM orders FOR TIMESTAMP AS OF '2026-08-01 10:00:00';
-- → Iceberg 找到 timestamp-ms 最接近的 snapshot

-- 用 snapshot-id 查询
SELECT * FROM orders FOR VERSION AS OF 200;
-- → Iceberg 直接用 snapshot-id=200
```

### 生产中常见问题

| 问题 | 现象 | 原因 |
|------|------|------|
| **snapshot 太多导致 metadata.json 变大** | 表加载慢 | 数万个 snapshot 记录在 metadata.json 里 |
| **time travel 查不到数据** | 返回空 | snapshot 已被 `expire_snapshots` 清理 |
| **时间戳不精确** | `FOR TIMESTAMP` 匹配到错误快照 | 高并发写入时两个 snapshot 时间戳只差几 ms |
| **长链遍历慢** | 规划慢 | 找"快照 100 后第一个快照"需要遍历链 |

---

## 七、Version Rollback（版本回滚）

### 实现原理

回滚就是 `current-snapshot-id` 从 300 改回 200：

```sql
CALL catalog.system.rollback_to_snapshot('orders', 200);
```

```
内部操作:
  1. 校验 snapshot-id=200 存在
  2. 写新 metadata.json:
     current-snapshot-id: 200     ← 不再是 300
  3. snapshot 300 和之后的数据文件还在，但不再被任何"当前"指针引用
  4. 下次 expire_snapshots 时，300 被清理
```

**回滚实际上是"往前跳一个快照"，不是"删除"后面的数据。** 快照是个单向不可变链表，回滚只是移动指针。

### 生产中常见问题

| 问题 | 现象 | 原因 |
|------|------|------|
| **回滚后数据没回来** | 还是老的 | expire_snapshots 已清理了目标 snapshot |
| **回滚后新数据丢失** | 当前快照的数据不可见 | 这是回滚的预期行为 |
| **并发回滚冲突** | 两个用户同时回滚到不同快照 | 最后一次 commit 胜出 |

---

## 八、Scan Planning（扫描规划）

这才是 Iceberg 真正的核心能力 — **在只有一个 CPU 的机器上也能高效规划 PB 级表的扫描。**

### 实现原理

传统 Hive 的做法：

```
SELECT * FROM huge_table WHERE amount > 5000;

Hive:
  1. ls s3://bucket/hive/warehouse/dt=2026-08-01/  ← 列出所有文件 (S3 LIST O(n))
  2. ls s3://bucket/hive/warehouse/dt=2026-08-02/
  ... (几万个分区)
  → 然后才一个个打开 parquet 读 footer
```

Iceberg 的做法：

```
SELECT * FROM huge_table WHERE amount > 5000;

Iceberg:
  1. 读当前 snapshot → manifest-list (一个 avro 文件，几百 KB)
  2. 读 manifest-list → 列出所有 manifest 文件路径 + partition range
  3. 根据 WHERE amount > 5000 → 检查每个 manifest 的 partition range
     → manifest-028 分区 dt=2026-01~06 → 跳过（如果按 dt 分区）
     → manifest-045 分区 dt=2026-07~09 → 包含
  4. 读选中的 manifest → 列出每个 parquet + 每列的 min/max/null_count
  5. 根据 WHERE amount > 5000 → 检查每个 parquet 的 amount 列 stats
     → parquet-A: amount range [10, 100] → max 100 < 5000 → 跳过
     → parquet-B: amount range [1000, 20000] → overlap → 需要读
     → parquet-C: amount range [6000, 30000] → min 6000 > 5000 → 全部命中
```

**不需要 `ls S3` — 所有文件路径都在 manifest 里写好了。不需要分布式引擎 — 整个规划过程是读几个小的 avro 文件。**

---

## 九、Advanced Filtering（高级过滤/Data Skipping）

### 实现原理

在 manifest 里，Iceberg 为每个 data file 记录了列的统计信息：

```json
{
  "data_file": "s3://bucket/.../00000-xxx.parquet",
  "file_size_in_bytes": 5242880,
  "record_count": 10000,
  "partition": {"ts_day": "2026-08-09"},
  "lower_bounds": {        ← 每列的 min 值
    1: [1],
    3: [100.0]
  },
  "upper_bounds": {        ← 每列的 max 值
    1: [9999],
    3: [50000.0]
  },
  "null_value_counts": {   ← 每列的 null 数
    2: [0]
  }
}
```

Iceberg 根据这些 stats 做 **data skipping**：

| 查询条件 | Iceberg 判断 | 结果 |
|---------|-------------|------|
| `WHERE amount > 60000` | 文件 max(amount)=50000 < 60000 | **跳过** |
| `WHERE amount > 5000` | 文件 min(amount)=100, max(amount)=50000，overlap | **读取** |
| `WHERE amount < 50` | 文件 min(amount)=100 > 50 | **跳过** |
| `WHERE id = 5000` | 文件 min(id)=1, max(id)=9999，overlap | **读取**（无 bloom filter 时） |
| `WHERE name IS NULL` | 文件 null_count(name)=0 | **跳过** |

---

## 十、current-schema-id 与 snapshot schema 映射

### 核心规则：每个 snapshot 独立记录自己用的是哪个 schema

```json
{
  "current-schema-id": 2,

  "schemas": [
    {"schema-id": 0, "fields": [{id:1,name:"id"},{id:2,name:"name"},{id:3,name:"amount"}]},
    {"schema-id": 1, "fields": [{id:1,name:"id"},{id:2,name:"name"},{id:3,name:"amount"},{id:4,name:"email"}]},
    {"schema-id": 2, "fields": [{id:1,name:"id"},{id:3,name:"amount"},{id:4,name:"email"}]}
  ],

  "snapshots": [
    {"snapshot-id": 100, "schema-id": 0, ...},   ← 快照 100 用 v1 schema
    {"snapshot-id": 200, "schema-id": 1, ...},   ← 快照 200 用 v2 schema
    {"snapshot-id": 300, "schema-id": 2, ...}    ← 快照 300 用 v3 schema
  ]
}
```

**每个 snapshot 带自己的 `schema-id`，读哪个 snapshot 就用哪个 schema。**

### 实际读取时

```
当前表状态:
  current-snapshot-id = 300
  current-schema-id = 2

SELECT * FROM orders (不指定快照)
  → 读 snapshot 300 → schema-id=2 → 返回 id, amount, email

SELECT * FROM orders FOR VERSION AS OF 100 (time travel)
  → 读 snapshot 100 → schema-id=0 → 返回 id, name, amount
```

**同一个 parquet 文件，在不同 snapshot 下被读取，用不同的 schema 解释：**

```
parquet: 物理存了 {id:1, name:"iPhone", amount:6999, email:null}

用 schema-id=0 读 → 只取 id, name, amount → 返回 3 列
用 schema-id=2 读 → 只取 id, amount, email → 返回 3 列，name 不在结果里
```

`current-schema-id` 只是"新写入时默认用哪个 schema"的快捷方式。真正决定读取 schema 的，是你要读的那个 snapshot 的 `schema-id`。

---

## 十一、Serializable Isolation & Optimistic Concurrency

### 实现原理

Iceberg 用 **乐观并发控制 (OCC)** — 没有锁，提交时检测冲突：

```
写入者 A:
  1. 读当前 metadata.json → base-version=5
  2. 写 parquet + manifest + 新 metadata.json
  3. 提交: "指针从 version-5 更新到我的 version-6"

写入者 B (同时):
  1. 读当前 metadata.json → base-version=5
  2. 写 parquet + manifest + 新 metadata.json
  3. 提交: "指针从 version-5 更新到我的 version-6"

Polaris:
  4. A 提交成功 → version=6 (A 的)
  5. B 提交失败 → "version 不对，当前已是 6，你基于 5 做的"
  6. B 重试: 读 version-6 → 合并 A 的变更 → 基于 version-6 生成 version-7 → 提交成功
```

**读者永远不会看到半成品** — 因为 metadata.json 是原子替换（S3 PUT 覆盖），要么读到 version-5（旧），要么读到 version-6（新）。

### 生产中常见问题

| 问题 | 现象 | 原因 |
|------|------|------|
| **高并发写入冲突** | 频繁重试，写入慢 | 修改同一张表的 writer 太多 |
| **重试导致小文件** | 每次 retry 产生新 parquet | 失败的写入已写了部分文件 |
| **S3 最终一致性** | 读到旧 metadata | S3 LIST 延迟，Polaris 解决这个问题 |
| **长时间未提交** | 占用大量存储 | 写了一半的 orphan 文件没人清理 |
