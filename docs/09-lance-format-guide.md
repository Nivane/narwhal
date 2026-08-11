# Lance 列式格式深度指南

> 为什么 Parquet 之后还需要 Lance？列级索引、向量搜索、行级 upsert 是怎么做到的？

## 一、Lance 是什么

Lance 是 LanceDB 团队开发的现代化列式文件格式，定位是 **Parquet 的下一代替代方案**，特别为 ML/AI 工作负载优化。

```
传统数据栈:                      ML 数据栈:
  Parquet (ETL 优化)              Lance (ML 优化)
  面向批扫描                       面向随机访问
  不可变                           支持 upsert/delete
  无索引                           内置向量索引
  行组级读取                       列级读取
```

## 二、与 Parquet 的核心差异

### 2.1 存储布局

```
Parquet:
┌─────────────────────────────────────┐
│  Row Group 0                         │
│  ┌──────┬──────┬──────┬──────┐      │
│  │ col A│ col B│ col C│ col D│      │  ← 全列在一个 row group 里
│  └──────┴──────┴──────┴──────┘      │
│  Row Group 1                         │
│  ┌──────┬──────┬──────┬──────┐      │
│  │ col A│ col B│ col C│ col D│      │
│  └──────┴──────┴──────┴──────┘      │
└─────────────────────────────────────┘
读 col A 必须解压整个 row group 的所有列

Lance:
┌──────────────────────────────────┐
│  Column A: [page 1][page 2]...    │  ← 每列独立存储
│  Column B: [page 1][page 2]...    │     可以只读一列
│  Column C: [page 1][page 2]...    │
│  Column D: [page 1][page 2]...    │
│  Index:    [col A idx][vec idx]   │  ← 内置索引
└──────────────────────────────────┘
读 col A 只读 col A 的 page，不解压其他列
```

### 2.2 功能对比

| 特性 | Parquet | Lance |
|------|:---:|:---:|
| 全表扫描 | ✅ 极快 | ✅ 接近 |
| 读单列 | ❌ 需解压整个 row group | ✅ 只读目标列 page |
| 行级过滤 | ⚠️ 依赖 row group 统计 | ✅ 列级索引 + 谓词下推 |
| 向量搜索 | ❌ | ✅ IVF-PQ 索引 |
| 行级 upsert | ❌ 必须全量重写 | ✅ 仅写变更页 |
| 行级 delete | ❌ | ✅ 标记删除 + 后台合并 |
| 版本管理 | ❌ 手动文件命名 | ✅ 内置版本 |
| 文件体积 | 基准 | 通常小 20-30% |

## 三、列级索引

### 问题

Parquet 的 row group 内所有列混在一起。即使你只选 `SELECT amount FROM orders`，Parquet 也要解压整个 row group（包括 product、city、order_date 等不需要的列）。

### Lance 的方案

每列独立存储，列内再分 page。扫描 `amount` 列时：

```
Lance 内部:
  col_amount/
    page_0 → [1562 KB 连续数据]
    page_1 → [1562 KB 连续数据]
    ...
    bloom_filter → [快速判断某值是否存在]

读单列: 跳过其他所有列，只读 col_amount 的 page
读取量 = 该列 page 大小，而非 row group 大小
```

### 对比实测 (20 万行)

| 操作 | Lance | Parquet |
|------|-------|---------|
| 读单列 amount | 读取 ~1.5MB | 解压 ~3.1MB (整个 row group) |
| 单列过滤 LIMIT 5 | 0.9ms | 2ms |
| 文件体积 | 2212KB | 3099KB |

## 四、向量搜索

### 为什么需要内置向量搜索

ML 场景中常见需求：给定一个 embedding，找最相似的 top-k 条记录。传统方案：

```
SELECT * FROM embeddings
ORDER BY l2_distance(embedding, ?) LIMIT 10
```
这需要对所有 500 万条记录做暴力全表扫描。

### Lance 的 IVF-PQ 索引

```
┌────────────────────────────────────┐
│  IVF (Inverted File)               │
│  用 K-Means 将 5 万条分成 256 个簇  │
│                                    │
│  PQ (Product Quantization)         │
│  压缩 128 维 → 16×8 位子向量        │
│  存储量: 5万×128×4B = 25.6MB       │
│  压缩后: 5万×16×1B = 0.8MB         │
│                                    │
│  查询时:                           │
│   1. 比较查询向量 vs 256 个簇中心    │
│   2. 选最近 N 个簇                  │
│   3. 只在这 N 个簇内做精确比较       │
└────────────────────────────────────┘
```

### 实测

| 方法 | 5 万条 128 维 | 倍数 |
|------|-------------|------|
| 暴力搜索 | 912ms | 1x |
| IVF-PQ 索引 | 11ms | **80x** |
| 索引大小 | 0.8MB | 压缩 30x |

```python
ds.create_index(
    column="embedding",
    index_type="IVF_PQ",
    metric_type="L2",
    num_partitions=256,
    num_sub_vectors=16,
)

results = ds.to_table(
    nearest={"column": "embedding", "q": query_vec, "k": 5}
)
```

## 五、行级 upsert / delete

### Parquet 的问题

Parquet 是不可变格式。要"更新"3 行数据：
1. 读入整个文件
2. 在内存中修改 3 行
3. 重写整个文件

10GB 的表更新 3 行 → 读 10GB + 写 10GB。

### Lance 的方案

```
Lance upsert 流程:
  DELETE 旧行 (标记为墓碑) + APPEND 新行 (写入新 page)

Lance delete 流程:
  标记行 ID 为已删除，后台 compaction 时物理删除

代价: 仅写变更数据页 + 元数据更新，无需全量重写
```

```python
# 更新 id=0,1,2 的三行
ds.delete("id = 0 OR id = 1 OR id = 2")
lance.write_dataset(new_rows, path, mode="append")
```

## 六、版本化数据集

Lance 每次写入自动创建一个新版本：

```
v1: 初始 5 行
v2: append 5 行 → 10 行
v3: overwrite 3 行 → 3 行

时间旅行: ds.checkout(1) → 返回 v1 的只读快照 (5 行原始数据)
```

这比 Iceberg 的 snapshot 更底层——Lance 在文件格式层就支持版本，不依赖外部 catalog。

## 七、适用场景

| 场景 | 推荐格式 | 理由 |
|------|---------|------|
| 批 ETL (T+1) | Parquet | 生态成熟、Spark 深度集成 |
| 交互式分析 | Lance | 列级读取 + 过滤加速 |
| ML 训练数据 | **Lance** | 向量搜索 + 随机采样 + 快速迭代 |
| 特征存储 | **Lance** | upsert + 版本回退 |
| 向量数据库 | **Lance** | 内置 IVF-PQ，不额外部署 |
| 数据湖主存储 | Parquet | Iceberg/Delta 标准格式，工具链最广 |
| 高频更新表 | **Lance** | 行级 upsert 不重写全表 |

## 八、与 Iceberg 的集成

Iceberg v3 spec 已加入对 Lance 格式的一级支持：

```python
catalog.create_table("ml_db.embeddings", schema=..., properties={
    "write.format.default": "lance",
})
```

届时可以用 Iceberg 的 catalog + snapshot 隔离 + 时间旅行 + Lance 的列级索引和向量搜索。
