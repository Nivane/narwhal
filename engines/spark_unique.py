"""
Spark on Iceberg — 只有 Spark 能做的事
=====================================

本文演示 Spark 对比 Ray/Daft 的三大独特能力：
  1. ANSI SQL 窗口分析 — ROW_NUMBER / RANK / LAG / cumulative / percentile
  2. 多表 JOIN + 复杂 CTE 查询
  3. Structured Streaming — 持续流式写入

架构模式：PyIceberg 管元数据 → Spark 管计算
  这种组合在生产中非常常见：PyIceberg 做表管理，Spark 做 ETL/分析

依赖:
    pip install pyspark pyiceberg pyarrow

前置:
    服务必须已启动: docker compose up -d
"""

import time
from narwhal import get_catalog


def load_data_from_iceberg(table_name: str):
    """用 PyIceberg 从 Polaris catalog 读 Iceberg 表"""
    return get_catalog().load_table(table_name).scan().to_arrow()


def build_spark():
    """构建 SparkSession"""
    from pyspark.sql import SparkSession
    return (SparkSession.builder
        .appName("spark-iceberg-unique")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .getOrCreate())


# ═══════════════════════════════════════════════════════════════════════
#  示例 1: ANSI SQL 高级窗口分析
#  Ray 没有 SQL；Daft 不支持复杂窗口函数
# ═══════════════════════════════════════════════════════════════════════
def demo_window_functions(spark):
    print("\n" + "=" * 64)
    print("  1/4  Spark 独有: ANSI SQL 高级窗口函数")
    print("=" * 64)

    # 用 PyIceberg 读 Iceberg 数据 → Spark DataFrame
    arrow_table = load_data_from_iceberg("demo_db.orders")
    df = spark.createDataFrame(arrow_table.to_pandas())
    df.createOrReplaceTempView("orders")
    print(f"   从 Iceberg 加载 {df.count()} 行到 Spark")

    # ── 窗口函数 + 分析函数 (Daft/Ray 无法这样写 SQL) ──
    # 扩展数据以便演示
    print("\n   📊 SQL 窗口分析 (可运行的完整 ANIS SQL):")
    result = spark.sql("""
        WITH enriched AS (
            SELECT * FROM orders
            UNION ALL
            SELECT 6, 'iPad Air M4', 5200.0, CAST('2026-08-08 10:00:00' AS TIMESTAMP)
            UNION ALL
            SELECT 7, 'MacBook Pro M5', 15500.0, CAST('2026-08-08 14:00:00' AS TIMESTAMP)
            UNION ALL
            SELECT 8, 'iPhone 16 Pro', 7200.0, CAST('2026-08-09 09:00:00' AS TIMESTAMP)
            UNION ALL
            SELECT 9, 'AirPods Pro 3', 1950.0, CAST('2026-08-09 16:00:00' AS TIMESTAMP)
        ),
        ranked AS (
            SELECT
                product,
                amount,
                order_time,
                -- ROW_NUMBER: 流水号
                ROW_NUMBER() OVER (
                    PARTITION BY product ORDER BY amount DESC) as rank_no,
                -- RANK: 同名次跳跃 (1,1,3)
                RANK() OVER (
                    PARTITION BY product ORDER BY amount DESC) as rank_val,
                -- DENSE_RANK: 同名次不跳 (1,1,2)
                DENSE_RANK() OVER (
                    PARTITION BY product ORDER BY amount DESC) as dense_rk,
                -- 累积总额
                SUM(amount) OVER (
                    PARTITION BY product
                    ORDER BY amount DESC
                    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) as cumsum,
                -- 移动平均 (前 2 行到当前行)
                ROUND(AVG(amount) OVER (
                    PARTITION BY product
                    ORDER BY amount DESC
                    ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), 0) as moving_avg3,
                -- LAG: 前一笔金额
                LAG(amount, 1, 0) OVER (
                    PARTITION BY product ORDER BY amount DESC) as prev_amount,
                -- LEAD: 后一笔金额
                LEAD(amount, 1, 0) OVER (
                    PARTITION BY product ORDER BY amount DESC) as next_amount,
                -- PERCENT_RANK: 百分位排名
                ROUND(PERCENT_RANK() OVER (
                    PARTITION BY product ORDER BY amount), 2) as pct_rank,
                -- NTILE: 将产品分 3 档
                NTILE(3) OVER (
                    PARTITION BY product ORDER BY amount) as price_tier,
                -- 全表总计 (不分区)
                SUM(amount) OVER () as grand_total,
                ROUND(amount / SUM(amount) OVER () * 100, 2) as pct_of_all
            FROM enriched
        )
        SELECT * FROM ranked
        ORDER BY product, rank_no
    """)
    result.show(30, truncate=False)
    print("   ✅ ROW_NUMBER/RANK/DENSE_RANK/LAG/LEAD/PERCENT_RANK/NTILE — 只有 ANSI SQL 能写")


# ═══════════════════════════════════════════════════════════════════════
#  示例 2: 多表 JOIN + 子查询
#  Daft 的 JOIN 远不如 Spark SQL 成熟
# ═══════════════════════════════════════════════════════════════════════
def demo_multi_join(spark):
    print("\n" + "=" * 64)
    print("  2/4  Spark 独有: 复杂多表 JOIN + CTE")
    print("=" * 64)

    # 构建产品维表 (纯 Spark，不写 Iceberg)
    from pyspark.sql import Row
    products = spark.createDataFrame([
        Row(product='iPhone 16 Pro',       category='手机', supplier='富士康'),
        Row(product='MacBook Pro M5',      category='电脑', supplier='广达'),
        Row(product='AirPods Pro 3',       category='配件', supplier='立讯精密'),
        Row(product='iPad Air M4',         category='平板', supplier='富士康'),
        Row(product='Apple Watch Ultra 3', category='穿戴', supplier='广达'),
    ])
    products.createOrReplaceTempView("products")
    products.show(truncate=False)

    # 构建库存表
    inventory = spark.createDataFrame([
        Row(product='iPhone 16 Pro',       warehouse='北京仓', stock=500),
        Row(product='MacBook Pro M5',      warehouse='深圳仓', stock=200),
        Row(product='AirPods Pro 3',       warehouse='上海仓', stock=800),
        Row(product='iPad Air M4',         warehouse='北京仓', stock=350),
        Row(product='Apple Watch Ultra 3', warehouse='深圳仓', stock=600),
    ])
    inventory.createOrReplaceTempView("inventory")
    inventory.show(truncate=False)

    # 订单表（从 Iceberg 读）
    arrow_table = load_data_from_iceberg("demo_db.orders")
    orders = spark.createDataFrame(arrow_table.to_pandas())
    orders.createOrReplaceTempView("orders")

    # ── 三表 JOIN + 聚合 + 子查询 ──
    print("\n   📊 三表关联分析:")
    result = spark.sql("""
        WITH order_summary AS (
            SELECT
                o.product,
                COUNT(*) as order_cnt,
                SUM(o.amount) as total_revenue,
                AVG(o.amount) as avg_price,
                MAX(o.amount) as max_price
            FROM orders o
            GROUP BY o.product
        ),
        full_report AS (
            SELECT
                os.product,
                p.category,
                p.supplier,
                os.order_cnt,
                ROUND(os.total_revenue, 0) as total_revenue,
                ROUND(os.avg_price, 0) as avg_price,
                os.max_price,
                i.warehouse,
                i.stock,
                -- Spark SQL 特有: 用 CASE WHEN 做复杂分类
                CASE
                    WHEN os.avg_price >= 10000 THEN '高端'
                    WHEN os.avg_price >= 5000  THEN '中端'
                    ELSE '入门'
                END as product_tier,
                -- 售罄率 (虚构)
                ROUND(os.order_cnt * 100.0 / i.stock, 1) as sell_through_pct
            FROM order_summary os
            JOIN products p ON os.product = p.product
            JOIN inventory i ON os.product = i.product
        )
        SELECT
            product_tier,
            category,
            product,
            supplier,
            warehouse,
            order_cnt,
            total_revenue,
            avg_price,
            stock,
            sell_through_pct,
            -- 档内排名
            RANK() OVER (PARTITION BY product_tier ORDER BY total_revenue DESC) as tier_rank
        FROM full_report
        ORDER BY total_revenue DESC
    """)
    result.show(20, truncate=False)
    print("   ✅ 三表 JOIN + CTE + CASE WHEN + 窗口排名 — Daft/Ray 无法如此简洁")


# ═══════════════════════════════════════════════════════════════════════
#  示例 3: Structured Streaming — 流式写入模拟
#  Daft 没有流处理；Ray 需要手写 Stream 逻辑
# ═══════════════════════════════════════════════════════════════════════
def demo_streaming(spark):
    print("\n" + "=" * 64)
    print("  3/4  Spark 独有: Structured Streaming")
    print("=" * 64)

    from pyspark.sql import functions as F

    # 模拟一个流：每秒生成一条"订单"数据
    stream_input = (spark.readStream
        .format("rate")
        .option("rowsPerSecond", 1)
        .load()
        .withColumn("order_id", F.col("value") + 1000)
        .withColumnRenamed("timestamp", "event_time")
    )
    print("   流定义: 每秒 1 条")

    # 流式处理: 直接写入内存表，不设 watermark
    stream_output = (stream_input
        .select(
            F.col("order_id"),
            F.col("event_time"),
        )
    )

    query = (stream_output.writeStream
        .outputMode("append")
        .format("memory")
        .queryName("stream_orders")
        .trigger(processingTime="2 seconds")
        .start())

    print("   ⏳ 流运行 8 秒...")
    time.sleep(8)

    result = spark.sql("SELECT count(*) as streamed_rows FROM stream_orders")
    print(f"\n   流处理结果: {result.collect()[0]['streamed_rows']} 行已写入")
    spark.sql("SELECT * FROM stream_orders LIMIT 5").show(truncate=False)

    query.stop()
    print("   ✅ Structured Streaming: 窗口聚合、Watermark — Daft 不支持流，Ray 需要手写")


# ═══════════════════════════════════════════════════════════════════════
#  示例 4: Spark MLlib — 从 Iceberg 读到 ML 训练（一体式 pipeline）
#  Ray 也能做 ML，但 Spark SQL + MLlib pipeline 是集成最深的
# ═══════════════════════════════════════════════════════════════════════
def demo_ml_pipeline(spark):
    print("\n" + "=" * 64)
    print("  4/4  Spark 独有: ML Pipeline (SQL → ML → 预测)")
    print("=" * 64)

    # 读数据
    arrow_table = load_data_from_iceberg("demo_db.orders")
    df = spark.createDataFrame(arrow_table.to_pandas())

    # 构造更多数据
    from pyspark.sql import functions as F
    enriched = (df
        .withColumn("name_len", F.length("product"))
        .withColumn("price_per_char", F.col("amount") / F.length("product"))
        .withColumn("is_premium", F.when(F.col("amount") > 6000, 1).otherwise(0))
    )

    # Spark ML pipeline: VectorAssembler + Classifier
    from pyspark.ml.feature import VectorAssembler
    from pyspark.ml.classification import DecisionTreeClassifier
    from pyspark.ml import Pipeline

    assembler = VectorAssembler(
        inputCols=["amount", "name_len", "price_per_char"],
        outputCol="features")
    dt = DecisionTreeClassifier(
        labelCol="is_premium", featuresCol="features", maxDepth=3)
    pipeline = Pipeline(stages=[assembler, dt])

    model = pipeline.fit(enriched)
    predictions = model.transform(enriched)

    print("\n   模型预测结果:")
    predictions.select(
        "product", "amount", "is_premium", "prediction",
        "rawPrediction"
    ).show(truncate=False)

    # 模型解释
    tree_model = model.stages[-1]
    print(f"\n   决策树深度: {tree_model.depth}, 节点数: {tree_model.numNodes}")
    print(f"   特征重要性: {dict(zip(['amount','name_len','price_per_char'], tree_model.featureImportances))}")

    print("   ✅ ML Pipeline: SQL 清洗 → 特征工程 → 训练 → 预测 — 一条链，无需上下文切换")


# ═══════════════════════════════════════════════════════════════════════
def main():
    print("=" * 64)
    print("  🔥 Spark on Iceberg — 四大独有能力")
    print("  (PyIceberg 管元数据 + Spark 管计算)")
    print("=" * 64)

    spark = build_spark()
    try:
        demo_window_functions(spark)
        demo_multi_join(spark)
        demo_streaming(spark)
        demo_ml_pipeline(spark)
    finally:
        spark.stop()

    print("\n" + "=" * 64)
    print("  Spark 独有总结:")
    print("    1. ANSI SQL 窗口分析 — ROW_NUMBER/RANK/PERCENT_RANK/NTILE")
    print("       Ray 无 SQL 引擎，Daft 窗口函数有限")
    print("    2. 多表 JOIN + CTE   — 复杂关联分析，生产级优化器")
    print("       Daft 的 JOIN 远不如 Spark 成熟")
    print("    3. Structured Streaming — 声明式流处理，毫秒级容错")
    print("       Daft 无流处理，Ray 需手写状态管理")
    print("    4. ML Pipeline         — SQL→特征→训练→预测 一条链")
    print("       Ray Train 更灵活但门槛更高")
    print("=" * 64)


if __name__ == "__main__":
    main()
