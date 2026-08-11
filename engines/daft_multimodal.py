"""
Daft 多模态 — 图片/文本处理在 DataFrame 里
==========================================

Daft 对比 Spark/Ray 的独特多模态能力：
  - 图片列 native type，不用存文件路径字符串
  - decode_image / resize / image_to_tensor 都是惰性操作
  - 搭配 Iceberg 做"结构化数据 + 图片/文本"的统一分析

依赖:
    pip install daft pillow

运行:
    python examples/daft_multimodal.py
"""

import io
import numpy as np
import daft
import pyarrow as pa
from PIL import Image, ImageDraw


# ── 生成模拟图片 ────────────────────────────────────────────────────
def fake_image(width: int, height: int, color: str, text: str) -> bytes:
    """生成一张纯色+文字的图片，返回 PNG bytes"""
    img = Image.new("RGB", (width, height), color)
    draw = ImageDraw.Draw(img)
    draw.text((10, height // 2 - 10), text, fill="white")
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


# ═══════════════════════════════════════════════════════════════════
#  示例 1: 图片 DataFrame — 将图片二进制作为列操作
#  Spark/Ray 只能把图片路径当字符串存，Daft 原生支持 binary→image
# ═══════════════════════════════════════════════════════════════════
def demo_image_dataframe():
    print("\n" + "=" * 64)
    print("  1/3  Daft 多模态: 图片 DataFrame")
    print("=" * 64)

    # 生成 5 张模拟"产品图片"
    images = [
        fake_image(800, 600, "navy", "iPhone 16 Pro"),
        fake_image(1024, 768, "darkred", "MacBook Pro M5"),
        fake_image(640, 480, "darkgreen", "AirPods Pro 3"),
        fake_image(900, 675, "darkblue", "iPad Air M4"),
        fake_image(600, 600, "black", "Apple Watch Ultra 3"),
    ]

    # 用 PyArrow Table 构建包含 binary 列的 DataFrame
    import pyarrow as pa
    table = pa.table({
        "product": pa.array(["iPhone 16 Pro", "MacBook Pro M5", "AirPods Pro 3",
                              "iPad Air M4", "Apple Watch Ultra 3"]),
        "price": pa.array([6999.0, 14999.0, 1899.0, 4799.0, 6499.0]),
        "image_bytes": pa.array(images, type=pa.binary()),
    })
    df = daft.from_arrow(table)
    print(f"   原始数据: {len(images)} 行 × 3 列 (含 {sum(len(img)/1024 for img in images):.0f} KB 图片)")

    # ── 把 binary 列解码为 image 类型 ──
    df = df.with_column("image", df["image_bytes"].decode_image())

    # ── 图片元数据提取 (惰性，不实际解码像素) ──
    df = df.with_column("img_width", df["image"].image_width())
    df = df.with_column("img_height", df["image"].image_height())
    df = df.with_column("img_mode", df["image"].image_mode())
    df = df.with_column("img_megapixels",
        (daft.col("img_width").cast(daft.DataType.float64()) *
         daft.col("img_height").cast(daft.DataType.float64())) / 1_000_000.0)

    print("\n   图片元数据:")
    result = df.select("product", "price", "img_width", "img_height",
                        "img_mode", "img_megapixels")
    result.show()

    # ── 图片处理: resize 到统一尺寸 (惰性) ──
    df = df.with_column("thumbnail", df["image"].resize(224, 224))
    df = df.with_column("thumb_w", df["thumbnail"].image_width())
    df = df.with_column("thumb_h", df["thumbnail"].image_height())
    print("\n   Resize 后 (统一 224x224):")
    df.select("product", "thumb_w", "thumb_h").show()

    print("   ✅ 图片作为 DataFrame 列: decode/resize/metadata 全是惰性操作")


# ═══════════════════════════════════════════════════════════════════
#  示例 2: 结构化 + 图片联合查询
#  WHERE price > 5000 AND image_width > 800
#  这种查询在传统架构需要 JOIN 两个系统
# ═══════════════════════════════════════════════════════════════════
def demo_structured_multimodal():
    print("\n" + "=" * 64)
    print("  2/3  Daft 多模态: 结构化+图片联合过滤")
    print("=" * 64)

    import pyarrow as pa
    # 生成更多数据
    products = ["iPhone", "MacBook", "iPad", "AirPods", "Watch"] * 6
    prices = [6999, 14999, 4799, 1899, 6499] * 6
    sizes = [(800, 600), (1024, 768), (900, 675), (640, 480), (600, 600)] * 6

    images = []
    for i, (p, pr, (w, h)) in enumerate(zip(products, prices, sizes)):
        images.append(fake_image(w + (i % 3) * 50, h, "darkblue", f"{p} #{i}"))

    table = pa.table({
        "product": pa.array(products),
        "price": pa.array(prices, type=pa.float64()),
        "category": pa.array(["手机", "电脑", "平板", "配件", "穿戴"] * 6),
        "image_bytes": pa.array(images, type=pa.binary()),
    })
    df = daft.from_arrow(table)
    df = df.with_column("image", df["image_bytes"].decode_image())
    df = df.with_column("img_w", df["image"].image_width())

    # ── 联合过滤: 结构化(price) + 图片属性(img_w) ──
    filtered = df.where(
        (df["price"] > 5000) & (df["img_w"] > 900)
    )
    print(f"\n   SQL: WHERE price > 5000 AND image_width > 900")
    result = filtered.select("product", "price", "category", "img_w")
    result.show()
    # count 触发计算
    cnt = result.to_arrow().num_rows
    print(f"\n   结果: {cnt} 行 (从 30 行中过滤)")
    print("   ✅ 一个 WHERE 同时过滤价格和图片属性 — 传统架构需要两套系统 JOIN")


# ═══════════════════════════════════════════════════════════════════
#  示例 3: 图片 → Tensor → ML (惰性 pipeline)
#  Spark 的图片处理需要额外库；Ray 需要显式写 actor
# ═══════════════════════════════════════════════════════════════════
def demo_image_to_tensor():
    print("\n" + "=" * 64)
    print("  3/3  Daft 多模态: 图片→Tensor→统计算子")
    print("=" * 64)

    import pyarrow as pa
    # 生成不同颜色的图片用于统计算子
    colors = ["red", "green", "blue", "yellow", "purple",
              "orange", "cyan", "pink", "white", "gray"]
    images = [fake_image(256, 256, c, c) for c in colors]

    table = pa.table({
        "color": pa.array(colors),
        "image_bytes": pa.array(images, type=pa.binary()),
    })
    df = daft.from_arrow(table)
    df = df.with_column("image", df["image_bytes"].decode_image())

    # ── image→tensor: Daft 直接输出数值 tensor，可以接 PyTorch/TF ──
    df = df.with_column("tensor", df["image"].image_to_tensor())
    df = df.with_column("img_w", df["image"].image_width())
    df = df.with_column("img_h", df["image"].image_height())

    print("\n   图片 → Tensor (惰性，未触发计算):")
    df.select("color", "img_w", "img_h").show()

    # 触发计算拿到实际 tensor
    result = df.select("color", "tensor").to_arrow()
    print(f"\n   实际 Tensor shapes (CHW 格式):")
    for i in range(min(3, result.num_rows)):
        color = result.column("color")[i].as_py()
        tensor_col = result.column("tensor")[i]
        # PyArrow FixedShapeTensor 或 list-array
        try:
            shape_str = str(tensor_col.type)
        except Exception:
            shape_str = "tensor"
        print(f"     {color:8s} → {shape_str}")

    print("   ✅ 图片→Tensor 一步完成，输出可直接喂给 PyTorch/TensorFlow")


# ═══════════════════════════════════════════════════════════════════
def main():
    print("=" * 64)
    print("  🎨  Daft 多模态 — 图片/文本在 DataFrame 里的原生处理")
    print("=" * 64)

    demo_image_dataframe()
    demo_structured_multimodal()
    demo_image_to_tensor()

    print("\n" + "=" * 64)
    print("  Daft 多模态总结:")
    print("    1. 图片列是第一等公民 — 直接存 binary→decode→image type")
    print("    2. 联合过滤          — 一个 WHERE 过滤结构化+图片属性")
    print("    3. Image→Tensor     — 惰性 pipeline，直接输出 ML-ready tensor")
    print("")
    print("  Spark 做这个需要: SparkImage + BinaryType + UDF")
    print("  Ray 做这个需要:  手动写 actor + PIL")
    print("  Daft:            DataFrame API 一行搞定，惰性执行")
    print("=" * 64)


if __name__ == "__main__":
    main()
