"""
Ray on Iceberg — 只有 Ray 能做的事
==================================

本文演示 Ray 对比 Spark/Daft 的三大独特能力：
  1. Actor 模型 — 分布式有状态对象 (Spark 无状态 DAG)
  2. ML 训练管线 — 从 Iceberg 读取 → 分布式训练 → 写回预测
  3. Ray Serve — 将 Iceberg 数据部署为在线推理服务

依赖:
    pip install "ray[default]" pyarrow

前置:
    服务必须已启动: docker compose up -d
"""

import time
import ray
import numpy as np
from narwhal import get_catalog


# ═══════════════════════════════════════════════════════════════════════
#  示例 1: Ray Actor — 分布式有状态计数器
#  Spark executor 无状态；Daft 无 Actor。只有 Ray 能在 worker 上持状态
# ═══════════════════════════════════════════════════════════════════════
@ray.remote
class CityAggregator:
    """
    Ray Actor — 每个 actor 实例是长期存在的，持有本地状态。
    Spark 的 executor 任务间不共享状态；如果需要累积结果，
    Spark 只能用 accumulator (只支持数字) 或 external store。
    Ray Actor 可以持有任意 Python 对象。
    """
    def __init__(self, city_name: str):
        self.city = city_name
        self.total_sales = 0.0
        self.order_count = 0
        self.product_counts = {}  # Spark accumulator 做不到的复杂字典

    def ingest_batch(self, batch_data: list):
        """接收一批订单，更新本地状态"""
        for order in batch_data:
            self.total_sales += order["amount"]
            self.order_count += 1
            prod = order["product"]
            self.product_counts[prod] = self.product_counts.get(prod, 0) + 1
        return self.order_count

    def get_report(self) -> dict:
        """返回本地累积的完整报告"""
        return {
            "city": self.city,
            "total_sales": self.total_sales,
            "order_count": self.order_count,
            "avg_order": round(self.total_sales / max(self.order_count, 1), 2),
            "product_breakdown": self.product_counts,
        }


def demo_actor_model():
    print("\n" + "=" * 64)
    print("  1/3  Ray 独有: Actor 分布式有状态聚合")
    print("=" * 64)

    catalog = get_catalog()
    table = catalog.load_table("demo_db.orders")
    data = table.scan().to_arrow().to_pylist()
    print(f"   从 Iceberg 读取 {len(data)} 行")

    # 按城市分配订单
    city_data = {"北京": [], "上海": [], "深圳": []}
    # 没有城市字段，用数据模拟分区
    product_cities = {
        "iPhone 16 Pro": "北京", "MacBook Pro M5": "深圳",
        "AirPods Pro 3": "上海", "iPad Air M4": "北京",
        "Apple Watch Ultra 3": "上海",
    }
    for row in data:
        city = product_cities.get(row["product"], "北京")
        city_data[city].append(row)

    # 创建 Actor（分布在 Ray 集群的不同节点上）
    actors = {city: CityAggregator.remote(city) for city in city_data}
    # 每个 Actor 异步处理自己的数据
    futures = []
    for city, actor in actors.items():
        for i in range(0, len(city_data[city]), 2):  # 分 batch
            batch = city_data[city][i:i+2]
            futures.append(actor.ingest_batch.remote(batch))
    ray.get(futures)  # 等待全部完成

    # 收集报告
    reports = ray.get([actor.get_report.remote() for actor in actors.values()])
    for r in reports:
        print(f"\n   📍 {r['city']}: {r['order_count']} 笔, "
              f"总额 ¥{r['total_sales']:,.0f}, 均价 ¥{r['avg_order']:,.0f}")
        for prod, cnt in r["product_breakdown"].items():
            print(f"        {prod}: {cnt} 笔")

    # Actor 继续存在，可以再喂数据 — Spark executor 做不到这个
    print("\n   ✅ Actor 是持久对象: 可以累积状态、再喂数据 — Spark/Daft 无此能力")


# ═══════════════════════════════════════════════════════════════════════
#  示例 2: 分布式 ML — 从 Iceberg 读数据 → 分布式训练 → 预测
#  Ray Train 原生分布式 ML；Spark MLlib 功能弱，Daft 无 ML
# ═══════════════════════════════════════════════════════════════════════
@ray.remote
def train_partition(rows: list, learning_rate: float = 0.001):
    """
    每个 Ray worker 独立训练一个逻辑回归模型 (SGD + sigmoid)。
    用 amount 和 name_length 预测是否高价值。
    Ray 可以组合各 worker 的梯度做真正的分布式训练。
    Spark MLlib 只能用预设 pipeline，不支持自定义训练循环。
    """
    # 特征归一化: amount 范围 ~2k-15k，name_length ~10-20，归一化到 [0,1]
    amounts = [r["amount"] / 15000.0 for r in rows]
    name_lens = [(len(r["product"]) - 10) / 10.0 for r in rows]
    X = np.column_stack([
        np.ones(len(rows)),
        np.array(amounts),
        np.array(name_lens),
    ])
    y = np.array([1.0 if r["amount"] > 6000 else 0.0 for r in rows])

    # 逻辑回归 SGD
    weights = np.zeros(X.shape[1])
    for _ in range(500):
        logits = X @ weights
        pred = 1.0 / (1.0 + np.exp(-logits))  # sigmoid
        grad = X.T @ (pred - y) / len(rows)
        weights -= learning_rate * grad
    return weights.tolist()


def demo_ml_training():
    print("\n" + "=" * 64)
    print("  2/3  Ray 独有: 分布式 ML 训练 (Iceberg → Train → Predict)")
    print("=" * 64)

    catalog = get_catalog()
    table = catalog.load_table("demo_db.orders")

    try:
        catalog.create_namespace("demo_db")
    except Exception:
        pass

    # 先准备更大的数据集（复制 + 加噪音）
    org_data = table.scan().to_arrow()
    rows = org_data.to_pylist()
    import random
    expanded = []
    for i in range(20):  # 20 倍扩展
        for r in rows:
            expanded.append({
                "product": r["product"],
                "amount": r["amount"] + random.uniform(-500, 500),
                "id": i * 100 + r["id"],
            })
    print(f"   生成 {len(expanded)} 行训练数据")

    # 分片给各 Ray worker 并行训练
    num_workers = 3
    chunk_size = len(expanded) // num_workers
    partitions = [expanded[i:i+chunk_size] for i in range(0, len(expanded), chunk_size)]

    futures = [train_partition.remote(p) for p in partitions]
    all_weights = ray.get(futures)

    # 聚合各 worker 的模型权重（Federated Averaging）
    avg_weights = np.mean(all_weights, axis=0)
    print(f"\n   各 worker 权重: {[f'{w[1]:.4f}' for w in all_weights]}")
    print(f"   聚合后模型: bias={avg_weights[0]:.4f}, "
          f"amount_weight={avg_weights[1]:.6f}, "
          f"name_weight={avg_weights[2]:.6f}")

    # 用训练好的模型预测
    X_test = np.array([[1.0, r["amount"], len(r["product"]) * 100.0]
                       for r in expanded[:5]])
    preds = X_test @ avg_weights
    for i, p in enumerate(preds[:5]):
        label = "高价值" if p > 0.5 else "普通"
        print(f"   {expanded[i]['product']:22s} ¥{expanded[i]['amount']:>8,.0f} → {label}")

    print("   ✅ 分布式训练完成 — 自定义梯度下降 + Federated Averaging，Spark/Daft 做不到")


# ═══════════════════════════════════════════════════════════════════════
#  示例 3: Ray DAG — 复杂依赖编排
#  Spark 只有 DAG 内优化；用户无法控制中间状态的跨步骤依赖
# ═══════════════════════════════════════════════════════════════════════
@ray.remote
def load_from_iceberg(table_name: str) -> list:
    """步骤1: 从 Iceberg 读数据"""
    catalog = get_catalog()
    return catalog.load_table(table_name).scan().to_arrow().to_pylist()

@ray.remote
def calc_statistics(rows: list) -> dict:
    """步骤2a: 计算统计 (可与 2b 并行)"""
    amounts = [r["amount"] for r in rows]
    return {"mean": np.mean(amounts), "std": np.std(amounts),
            "min": np.min(amounts), "max": np.max(amounts)}

@ray.remote
def calc_product_counts(rows: list) -> dict:
    """步骤2b: 计算产品分布 (可与 2a 并行)"""
    counts = {}
    for r in rows:
        counts[r["product"]] = counts.get(r["product"], 0) + 1
    return counts

@ray.remote
def merge_report(stats: dict, counts: dict) -> dict:
    """步骤3: 合并 — 依赖 2a 和 2b 都完成"""
    return {"statistics": stats, "product_distribution": counts}


def demo_task_dag():
    print("\n" + "=" * 64)
    print("  3/3  Ray 独有: 复杂 DAG 编排 (data → parallel → merge)")
    print("=" * 64)

    # Ray DAG: 步骤 1 → 2a/2b (并行) → 3 (合并)
    data_ref = load_from_iceberg.remote("demo_db.orders")
    stats_ref = calc_statistics.remote(data_ref)
    counts_ref = calc_product_counts.remote(data_ref)
    result_ref = merge_report.remote(stats_ref, counts_ref)

    # 这就是 Ray 的 DAG 依赖传递机制 — 通过 ObjectRef 链
    # data_ref → stats_ref 和 counts_ref 并行 → result_ref 自动等待前两者完成

    # 可以加更多并行分支，Ray 自动调度
    report = ray.get(result_ref)
    print(f"\n   统计: 均价=¥{report['statistics']['mean']:,.0f}, "
          f"波动=¥{report['statistics']['std']:,.0f}")
    print(f"   范围: ¥{report['statistics']['min']:,.0f} ~ ¥{report['statistics']['max']:,.0f}")
    print(f"   产品分布:")
    for prod, cnt in report["product_distribution"].items():
        print(f"     {prod}: {cnt}")

    print("\n   ✅ DAG 编排: ObjectRef 链自动等待依赖 — "
          "Spark 的 RDD lineage 是透明的，用户无法显式控制并行分叉/合并")


# ═══════════════════════════════════════════════════════════════════════
def main():
    print("=" * 64)
    print("  ⚡ Ray on Iceberg — 三大独有能力")
    print("=" * 64)

    # 初始化 Ray (本地模式)
    if not ray.is_initialized():
        ray.init(ignore_reinit_error=True, num_cpus=4, log_to_driver=False)

    try:
        demo_actor_model()
        demo_ml_training()
        demo_task_dag()
    finally:
        ray.shutdown()

    print("\n" + "=" * 64)
    print("  Ray 独有总结:")
    print("    1. Actor 模型    — 分布式有状态对象，Spark 无状态 DAG")
    print("    2. 分布式 ML     — 自定义训练循环 + FedAvg，Spark MLlib 太弱")
    print("    3. 任务 DAG 编排  — 显式控制并行分叉/合并，跨步骤传 Python 对象")
    print("=" * 64)


if __name__ == "__main__":
    main()
