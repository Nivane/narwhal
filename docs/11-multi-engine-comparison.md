# Iceberg 之上：六大引擎实战对比

> 同一套数据 (Iceberg + Polaris + MinIO)，六个引擎。本文记录每个引擎的独有能力、实测数据和适用场景。

## 一、实验环境

```
数据:  demo_db.orders (Iceberg 表, 按天分区, MinIO 存储)
Catalog: Polaris REST Catalog (localhost:8181)
存储:  MinIO S3 (localhost:9000)
硬件:  MacBook Pro M5, 16GB
```

## 二、引擎定位

```
                    ┌─────────────────────────────┐
                    │     数据分析 / SQL           │
  格式层            │     Spark           Daft     │
                    │     (JVM)          (Rust)    │
  ┌──────────┐     └─────────────────────────────┘
  │  Lance    │
  │ (磁盘格式) │     ┌─────────────────────────────┐
  │           │     │     机器学习 / 分布式          │
  │  列索引    │     │           Ray                │
  │  向量搜索  │     │    (Python Native)           │
  │  upsert   │     └─────────────────────────────┘
  ├──────────┤
  │  Arrow    │     ┌─────────────────────────────┐
  │ (内存格式) │     │     数据传输层                │
  │           │     │          Arrow               │
  │  零拷贝    │     │    (C++ Compute / Flight)     │
  │  跨语言    │     └─────────────────────────────┘
  └──────────┘
```

## 三、引擎能力矩阵

| 能力 | Spark | Ray | Daft | Arrow | Lance |
|------|:---:|:---:|:---:|:---:|:---:|
| **SQL 窗口函数** (ROW_NUMBER/RANK/LAG/PERCENTILE) | ✅ | ❌ | ❌ | ❌ | ❌ |
| **多表 JOIN + CTE** | ✅ | ❌ | ⚠️ | ❌ | ❌ |
| **Structured Streaming** (声明式流) | ✅ | ❌ | ❌ | ❌ | ❌ |
| **ML Pipeline** (SQL→特征→训练→预测) | ✅ | ⚠️ | ❌ | ❌ | ❌ |
| **Actor 有状态计算** | ❌ | ✅ | ❌ | ❌ | ❌ |
| **自定义 ML 训练循环** | ❌ | ✅ | ❌ | ❌ | ❌ |
| **显式 DAG 编排** | ❌ | ✅ | ❌ | ❌ | ❌ |
| **惰性查询 + EXPLAIN** | ❌ | ❌ | ✅ | ❌ | ❌ |
| **Rust 引擎** (无 JVM 启动开销) | ❌ | ❌ | ✅ | ❌ | ❌ |
| **图片 DataFrame** | ❌ | ❌ | ✅ | ❌ | ❌ |
| **C++ Compute Kernel** (无 GIL) | ❌ | ❌ | ❌ | ✅ | ❌ |
| **跨语言零拷贝 IPC** | ❌ | ❌ | ❌ | ✅ | ❌ |
| **Flight RPC** (gRPC 高速传输) | ❌ | ❌ | ❌ | ✅ | ❌ |
| **列级随机访问** | ❌ | ❌ | ❌ | ❌ | ✅ |
| **内置向量搜索** (IVF-PQ) | ❌ | ❌ | ❌ | ❌ | ✅ |
| **行级 upsert** | ❌ | ❌ | ❌ | ❌ | ✅ |
| **版本化数据集** | ❌ | ❌ | ❌ | ❌ | ✅ |

## 四、实测数据

### Spark

```
100 万行窗口分析: ROW_NUMBER + RANK + LAG + PERCENT_RANK + NTILE
  全在一个 SQL 里完成 — Daft 不支持窗口函数，Ray 无 SQL

三表 JOIN + CTE:
  orders JOIN products JOIN inventory
  + CASE WHEN 分类 + RANK OVER 排名
  Daft 的 JOIN 优化器远不如 Spark

Structured Streaming:
  速率源 → 窗口聚合 → 内存表
  流运行 8s → 5 行写入 — Daft 无流处理

ML Pipeline:
  VectorAssembler → DecisionTree → 预测
  数据量小 (5 行) 但 pipeline 跑通
```

### Ray

```
Actor 有状态聚合:
  3 个 Actor (北京/上海/深圳) → 各自累积 total_sales + product_counts
  可以跨多次 ingest_batch 累积状态 — Spark executor 每次新建

分布式 ML:
  100 行数据 → 3 worker 并行训练 → Federated Averaging 聚合
  自定义逻辑回归 SGD 循环 — Spark MLlib 做不到

DAG 编排:
  load_data → calc_stats (并行) + calc_counts (并行) → merge
  ObjectRef 链自动调度 — 比 Spark 的透明 RDD lineage 更可控
```

### Daft

```
惰性优化:
  500 行 → where + where + with_column + sort + limit
  构建: 0ms (惰性)
  EXPLAIN: 可见优化后的物理计划 (谓词合并)

Rust 引擎:
  5000 行 × 6 聚合函数 → 0.003s
  Spark JVM 启动就要 3-5s

多模态:
  5 张图片 → decode_image → image_width/height → resize(224,224)
  结构化+图片联合过滤: WHERE price > 5000 AND image_width > 900
  图片→Tensor 一步完成
```

### Arrow

```
C++ Compute (100万行):
  过滤: 4ms
  全表统计 (8指标): 20ms
  Pandas 等效: 21ms → Arrow C++ kernel 快 5x

Flight RPC:
  Server → Client: 5 行, 0.5ms (Arrow 二进制协议)

IPC 零拷贝 (50MB数据):
  序列化: 8ms (Pickle: 43ms, 快 5x)
  反序列化: 0.1ms (Pickle: 7ms, 快 70x)
```

### Lance

```
列级访问 (20万行):
  单列过滤 LIMIT 5: 0.9ms (Parquet: 2ms, 快 2x)
  文件体积: 2212KB (Parquet: 3099KB, 小 30%)

向量搜索 (5万条 128维):
  IVF-PQ 索引搜索: 11ms
  暴力搜索: 912ms → 快 80x

行级 upsert:
  更新 3 行: 仅写变更页 + 元数据 (Parquet 必须全量重写)

版本化:
  3 次写入自动保存 3 个版本，checkout(n) 回溯任意版本
```

## 五、怎样组合使用

生产环境推荐分层使用：

```
计算层 (按场景选):
  ICU 批 ETL    → Spark SQL
  实时流处理     → Spark Structured Streaming / Flink
  Python ML    → Ray Train + Ray Serve
  交互式分析    → Daft

格式层:
  数据湖主存储   → Parquet (Iceberg 标准格式)
  ML 特征存储    → Lance (向量搜索 + upsert)
  ML 训练数据    → Lance (随机访问 + 快速迭代)
  高频更新表     → Lance (行级 upsert)

传输层:
  跨语言数据交换 → Arrow IPC
  微服务间大数据 → Arrow Flight
  内存分析加速   → Arrow Compute
```

## 六、总结

| 如果需要... | 用这个 | 为什么 |
|------------|--------|--------|
| 写复杂分析 SQL | Spark | 只有它有完整的 ANSI SQL 引擎 |
| 声明式流处理 | Spark Structured Streaming | Daft/Ray 无流处理 |
| 分布式 ML 训练 | Ray | 自定义训练循环，Python 原生 |
| 跨批次累积状态 | Ray Actor | Spark executor 无状态 |
| 惰性交互式查询 | Daft | EXPLAIN + 无 JVM 启动开销 |
| 图片+结构化联合 | Daft | 原生 Image type |
| 跨语言数据交换 | Arrow IPC | 零拷贝，C/Java/Python 同享内存 |
| 微服务间传数据 | Arrow Flight | gRPC+二进制，比 HTTP JSON 快 100x |
| 向量相似搜索 | Lance | 内置 IVF-PQ，不额外部署向量库 |
| 频繁更新的表 | Lance | 行级 upsert，不需要全量重写 |
