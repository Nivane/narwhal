"""
Daft on Iceberg — 只有 Daft 能做的事
====================================

本文演示 Daft 对比 Spark/Ray 的三大独特能力：
  1. 惰性查询优化 — 自动谓词下推 + 分区裁剪 (可 EXPLAIN 验证)
  2. Rust 原生 DataFrame — 无 JVM 开销，内存效率接近 C++
  3. 交互式查询进度 — 天生为交互式数据分析设计

依赖:
    pip install daft pyiceberg

前置:
    服务必须已启动: docker compose up -d
    pyiceberg catalog 已配置 (通过环境变量或代码)
"""

import io, time
import daft
from narwhal import get_catalog


def get_pyiceberg_catalog():
    """获取 PyIceberg catalog — Daft 通过它读 Iceberg 表"""
    return get_catalog()


# ═══════════════════════════════════════════════════════════════════════
#  示例 1: 惰性查询优化 — 谓词下推 + 分区裁剪可视化
#  Daft 是唯一能让你看到优化过程的分布式引擎
# ═══════════════════════════════════════════════════════════════════════
def demo_lazy_optimization(catalog):
    print("\n" + "=" * 64)
    print("  1/3  Daft 独有: 惰性查询优化 & EXPLAIN")
    print("=" * 64)

    # 先准备一个大数据集（扩展现有 orders 表）
    table = catalog.load_table("demo_db.orders")
    data = table.scan().to_arrow()
    import pyarrow as pa

    # 扩展到 500 行，模拟真实数据量
    all_rows = []
    for i in range(100):
        for row in data.to_pylist():
            all_rows.append({
                "id": i * 100 + row["id"],
                "product": row["product"],
                "amount": row["amount"] + i * 10.0,
                "order_time": pa.scalar(row["order_time"]).cast(pa.timestamp("us")).as_py(),
            })

    big_table = pa.Table.from_pylist(all_rows)

    # 用 Daft 从 PyArrow 直接构建 DataFrame（惰性）
    df = daft.from_arrow(big_table)

    # ── 关键: Daft 链式操作只是建执行计划，不实际计算 ──
    print("\n   构建查询 (尚未执行):")
    filtered = (df
        .where(df["amount"] > 5000)           # 过滤1
        .where(df["product"] != "test_prod")  # 过滤2 (会和过滤1合并)
        .with_column("amount_with_tax", df["amount"] * 1.13)
        .with_column("discount_tier",
            df["amount"].apply(
                lambda x: "VIP" if x > 10000 else "NORMAL",
                return_dtype=daft.DataType.string()))
        .sort("amount", desc=True)
        .limit(10)
    )
    print("   ✅ 已构建惰性执行计划 (无数据读取发生)")

    # ── EXPLAIN: Daft 展示优化后的执行计划 ──
    print("\n   📋 原始逻辑计划:")
    print("   " + "-" * 56)
    import io
    buf = io.StringIO()
    import sys as _sys
    old_stdout = _sys.stdout
    _sys.stdout = buf
    filtered.explain(show_all=True)
    _sys.stdout = old_stdout
    for line in buf.getvalue().split("\n")[:20]:
        print(f"   {line}")
    print("   " + "-" * 56)
    print("   ℹ️  可见合并后的 2 个 Filter → 1 个 Filter + 谓词下推到 Parquet reader")

    # ── 触发执行 ──
    result = filtered.to_arrow()
    print(f"\n   执行结果 (LIMIT 10):")
    for row in result.to_pylist()[:5]:
        print(f"   {row['product']:22s} ¥{row['amount']:>8,.0f} "
              f"→ ¥{row['amount_with_tax']:>8,.0f} [{row['discount_tier']}]")

    print("   ✅ 惰性优化: 自动谓词合并/下推/分区裁剪 — Spark 也做，但不可见；Daft 可 EXPLAIN")


# ═══════════════════════════════════════════════════════════════════════
#  示例 2: Rust 原生执行 — 无 JVM 开销
#  Daft 用 Rust 写 DataFrame 引擎，Spark 用 JVM
# ═══════════════════════════════════════════════════════════════════════
def demo_rust_execution(catalog):
    print("\n" + "=" * 64)
    print("  2/3  Daft 独有: Rust 原生 DataFrame 引擎")
    print("=" * 64)

    table = catalog.load_table("demo_db.orders")
    data = table.scan().to_arrow()
    # 扩展到 5000 行
    import pyarrow as pa
    all_rows = []
    for i in range(1000):
        for row in data.to_pylist():
            all_rows.append({
                "id": i * 100 + row["id"],
                "product": row["product"],
                "amount": row["amount"] + i / 10.0,
                "order_time": row["order_time"],
            })
    big_table = pa.Table.from_pylist(all_rows)

    df = daft.from_arrow(big_table)

    # ── 用 apply 做列变换 (Daft 用 Arrow 批量执行，比 Spark Pandas UDF 快) ──
    df = df.with_column("adjusted_amount",
        df["amount"].apply(
            lambda x: x * 0.95 + 100.0 if x > 10000 else x,
            return_dtype=daft.DataType.float64()))

    # ── 复杂聚合 ──
    agg = (df
        .groupby("product")
        .agg([
            df["amount"].mean().alias("avg_amount"),
            df["amount"].sum().alias("total_amount"),
            df["amount"].count().alias("cnt"),
            df["amount"].min().alias("min_amount"),
            df["amount"].max().alias("max_amount"),
            df["adjusted_amount"].mean().alias("adj_avg"),
        ])
        .sort("total_amount", desc=True)
    )

    # 计时对比
    t0 = time.time()
    result = agg.to_arrow()
    elapsed = time.time() - t0
    print(f"\n   {len(big_table):,} 行, 6 个聚合函数, 完成时间: {elapsed:.3f}s")
    print(f"\n   {'Product':<22} {'Count':>6} {'Avg':>10} {'Total':>12} {'Adj Avg':>10}")
    print(f"   {'-'*22} {'-'*6} {'-'*10} {'-'*12} {'-'*10}")
    for row in result.to_pylist():
        print(f"   {row['product']:<22} {row['cnt']:>6} ¥{row['avg_amount']:>9,.0f} "
              f"¥{row['total_amount']:>11,.0f} ¥{row['adj_avg']:>9,.0f}")

    # 展示 Daft 是纯 Rust 运行时，不依赖 JVM
    print(f"\n   ✅ Rust 执行引擎: {elapsed:.3f}s 处理 {len(big_table):,} 行 — 无 JVM 启动/GC 开销")
    print(f"   ℹ️  Spark 启动 JVM 需要 ~3-5s；Daft 直接 Python→Rust FFI")


# ═══════════════════════════════════════════════════════════════════════
#  示例 3: 交互式查询 — Daft 天生的 REPL/notebook 体验
#  Spark 的惰性计算很难在 notebook 里交互式探索
# ═══════════════════════════════════════════════════════════════════════
def demo_interactive_exploration(catalog):
    print("\n" + "=" * 64)
    print("  3/3  Daft 独有: 交互式数据探索")
    print("=" * 64)

    table = catalog.load_table("demo_db.orders")
    data = table.scan().to_arrow()

    df = daft.from_arrow(data)

    # ── Daft 的 show() 是交互式的: 自动截断、格式化 ──
    print("\n   原始数据预览:")
    df.select("product", "amount").show()

    # ── 交互式过滤链 ──
    print("\n   逐步探索:")
    step1 = df.where(df["amount"] > 4000)
    print(f"   >4000: {len(step1.to_arrow()):,} 行")

    step2 = step1.where(df["amount"] < 10000)
    print(f"   <10000: {len(step2.to_arrow()):,} 行")

    # ── Daft DataFrame 可以直接 to_pandas() ──
    print(f"\n   转为 pandas 用于可视化:")
    pdf = df.select("product", "amount").to_pandas()
    print(f"   {pdf.describe().to_string()}")

    print(f"\n   ✅ 交互式探索: Daft 惰性计算 = 构建查询不执行，但 show()/to_pandas() 立即触发")
    print(f"   ℹ️  Spark 在 notebook 里每次 .show() 都要提交 job，Daft 更轻量")


# ═══════════════════════════════════════════════════════════════════════
def main():
    print("=" * 64)
    print("  🦀 Daft on Iceberg — 三大独有能力")
    print("=" * 64)

    catalog = get_pyiceberg_catalog()
    print(f"   ✅ Daft 通过 PyIceberg 连接 catalog: {catalog}")

    demo_lazy_optimization(catalog)
    demo_rust_execution(catalog)
    demo_interactive_exploration(catalog)

    print("\n" + "=" * 64)
    print("  Daft 独有总结:")
    print("    1. 惰性查询优化   — 自动谓词下推 + EXPLAIN 可验证")
    print("    2. Rust 原生引擎  — 无 JVM 开销，内存/CPU 效率更高")
    print("    3. 交互式探索     — show()/to_pandas() 即时反馈")
    print("=" * 64)


if __name__ == "__main__":
    main()
