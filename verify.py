"""
Iceberg + Polaris REST Catalog 验证
-----------------------------------
Polaris 管理元数据（表 schema、分区、快照）、PyIceberg 直写 MinIO 数据文件
"""

import os

# ── MinIO S3 凭证（PyIceberg 需要直连 S3 读写数据文件）──────────
os.environ["AWS_ENDPOINT_URL"] = "http://localhost:9000"
os.environ["AWS_ACCESS_KEY_ID"] = "minioadmin"
os.environ["AWS_SECRET_ACCESS_KEY"] = "minioadmin"
os.environ["AWS_REGION"] = "us-east-1"
os.environ["AWS_ALLOW_HTTP"] = "true"

from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.types import (
    NestedField, IntegerType, StringType, DoubleType, TimestampType,
)
from pyiceberg.partitioning import PartitionSpec, PartitionField, DayTransform


def main():
    print("=" * 60)
    print("🧊  Iceberg + Polaris REST Catalog 验证")
    print("=" * 60)

    # ── 1. 获取 token 并连接 Polaris ──────────────────────────
    print("\n📡 [1/6] 连接 Polaris REST Catalog...")
    import subprocess, json as _json
    token_resp = _json.loads(subprocess.run([
        "curl", "-s", "http://localhost:8181/api/catalog/v1/oauth/tokens",
        "-d", "grant_type=client_credentials&scope=PRINCIPAL_ROLE:ALL&client_id=root&client_secret=s3cr3t",
    ], capture_output=True, text=True).stdout)
    token = token_resp["access_token"]

    catalog = load_catalog(
        "demo_catalog",
        **{
            "type": "rest",
            "uri": "http://localhost:8181/api/catalog",
            "token": token,
            "warehouse": "demo_catalog",
            # MinIO S3 配置（PyIceberg 直写数据文件需要）
            "s3.endpoint": "http://localhost:9000",
            "s3.access-key-id": "minioadmin",
            "s3.secret-access-key": "minioadmin",
            "s3.region": "us-east-1",
            "s3.path-style-access": "true",
        }
    )
    print(f"   ✅ 已连接: {catalog}")

    # ── 2. 创建 Namespace ────────────────────────────────────
    print("\n📂 [2/6] 创建 Namespace...")
    ns = "demo_db"
    try:
        catalog.create_namespace(ns)
        print(f"   ✅ Namespace '{ns}' 创建成功")
    except Exception as e:
        print(f"   ℹ️  {e}")

    # ── 3. 创建 Iceberg 表 ───────────────────────────────────
    print("\n🔨 [3/6] 创建 Iceberg 表...")
    table_name = f"{ns}.orders"

    schema = Schema(
        NestedField(1, "id", IntegerType()),
        NestedField(2, "product", StringType()),
        NestedField(3, "amount", DoubleType()),
        NestedField(4, "order_time", TimestampType()),
    )

    partition_spec = PartitionSpec(
        PartitionField(
            source_id=4, field_id=1000,
            transform=DayTransform(), name="order_date"
        )
    )

    try:
        table = catalog.create_table(
            identifier=table_name,
            schema=schema,
            partition_spec=partition_spec,
        )
        print(f"   ✅ 表 '{table_name}' 创建成功")
    except Exception as e:
        if "AlreadyExists" in str(e) or "already exists" in str(e).lower():
            print(f"   ℹ️  表已存在，加载并重建")
            catalog.drop_table(table_name)
            table = catalog.create_table(
                identifier=table_name,
                schema=schema,
                partition_spec=partition_spec,
            )
            print(f"   ✅ 表 '{table_name}' 重建成功")
        else:
            raise

    print(f"   📍 Location: {table.location()}")
    print(f"   📦 Partitions: {table.spec()}")

    # ── 4. 写入数据 ─────────────────────────────────────────
    print("\n✍️  [4/6] 写入测试数据...")
    import pyarrow as pa
    from datetime import datetime

    data = pa.table({
        "id": pa.array([1, 2, 3, 4, 5], type=pa.int32()),
        "product": pa.array([
            "iPhone 16 Pro", "MacBook Pro M5", "AirPods Pro 3",
            "iPad Air M4", "Apple Watch Ultra 3"
        ]),
        "amount": pa.array([6999.0, 14999.0, 1899.0, 4799.0, 6499.0]),
        "order_time": pa.array([
            datetime(2026, 8, 1, 10, 0, 0),
            datetime(2026, 8, 2, 14, 30, 0),
            datetime(2026, 8, 3, 9, 15, 0),
            datetime(2026, 8, 5, 16, 45, 0),
            datetime(2026, 8, 7, 11, 0, 0),
        ], type=pa.timestamp("us")),
    })

    table.append(data)
    print(f"   ✅ 写入 {data.num_rows} 行")

    # ── 5. 查询 ─────────────────────────────────────────────
    print("\n🔍 [5/6] 查询验证...")

    # 全表
    result = table.scan().to_arrow()
    print(f"\n   📊 全表扫描 ({result.num_rows} 行):")
    print(f"   {'id':>3}  {'product':<22} {'amount':>8}  order_time")
    print(f"   {'-'*3}  {'-'*22} {'-'*8}  {'-'*19}")
    for row in result.to_pylist():
        print(f"   {row['id']:>3}  {row['product']:<22} ¥{row['amount']:>7,.0f}  {row['order_time']}")

    # 过滤
    print(f"\n   🔎 过滤 (amount > 5000):")
    from pyiceberg.expressions import GreaterThanOrEqual
    filtered = table.scan(
        row_filter=GreaterThanOrEqual("amount", 5000.0)
    ).to_arrow()
    for row in filtered.to_pylist():
        print(f"   {row['id']:>3}  {row['product']:<22} ¥{row['amount']:>7,.0f}")

    # ── 6. 快照/元信息 ──────────────────────────────────────
    print("\n📊 [6/6] Iceberg 表元信息:")
    print(f"   Current Snapshot: {table.current_snapshot()}")
    print(f"   Snapshots: {len(table.snapshots())}")

    files = table.inspect.files()
    print(f"   Data Files ({len(files)}):")
    for f in files.to_pylist():
        print(f"     {f['file_path']}")
        print(f"       size={f['file_size_in_bytes']:,}  records={f['record_count']}")

    print("\n" + "=" * 60)
    print("🎉  Iceberg + Polaris 验证全部通过！")
    print("=" * 60)
    print("""
   MinIO Console: http://localhost:9001 (minioadmin / minioadmin)
   Polaris Health: http://localhost:8182/q/health
""")


if __name__ == "__main__":
    main()
