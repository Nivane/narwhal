# Arrow 深度解析

> Arrow 是整个现代数据栈的"隐形基础设施"。本文解释为什么它是几乎所有数据工具的底层。

## 一、Arrow 是什么

Arrow 定义了两样东西：
1. **内存列式数据格式** — 数据在内存中的布局规范
2. **跨语言协议** — 同一块内存 C++/Python/Java/Rust 都能读

```
不是文件格式 (Parquet/Lance 是)
不是数据库     (DuckDB/ClickHouse 是)
不提供查询引擎 (Spark/Daft 是)

定位: 数据的内存表示层 + 进程间传输层
```

## 二、内存列式布局

### 行式 vs 列式

```
行式布局 (传统):
内存: [id=1, name="Alice", age=30, id=2, name="Bob", age=25, ...]
       ← 一行接一行，所有列混在一起

算 SUM(age) 时:
  CPU 读取: id→跳过, name→跳过, age→用, id→跳过...
  缓存命中率极低

列式布局 (Arrow):
内存: [1,    2,    3,    4,    5   ] ← id 列的连续数组
      ["Alice","Bob","Carol",...] ← name 列连续
      [30,   25,   40,   ...] ← age 列连续

算 SUM(age) 时:
  CPU 读 age 列 → 连续内存 → SIMD 一次处理 4-8 个值 → L1 全命中
```

### 内存结构

```
Arrow Table
  ├── Schema: {("id", int64), ("name", utf8), ("amount", float64)}
  ├── Chunk 0 (RecordBatch)
  │   ├── Column "id":    [1, 2, 3]       ← int64, 24 bytes, 连续
  │   ├── Column "name":  ["Alice", ...]   ← utf8, 可变长
  │   └── Column "amount":[30.0, 25.0, ...] ← float64, 24 bytes, 连续
  └── Chunk 1 (RecordBatch)
      └── ...
```

**关键:** 列内数据是连续存放的 C 数组。不是 Python list，不是 Java ArrayList——是 `malloc` 出来的裸内存，所有语言都能直接读。

## 三、零拷贝：Arrow 最核心的能力

### 传统数据传递 (有拷贝)

```
Pandas DataFrame
  → pickle.dumps (序列化, 分配 Python 内存)
  → socket.send   (拷贝到内核缓冲区)
  → socket.recv   (拷贝到用户空间)
  → pickle.loads  (反序列化, 新建 Python 对象)

每一步都是 malloc + memcpy
```

### Arrow IPC (零拷贝)

```
进程 A: PyArrow Table (内存块 0x7f800000)
                        ↓ mmap 共享内存
进程 B: PyArrow Table (映射同一块 0x7f800000)

没有拷贝数据——只是把内存地址告诉进程 B
```

### 实测 (100,000 行 × 50MB)

| 操作 | Arrow IPC | Pickle | 倍数 |
|------|-----------|--------|------|
| 序列化 | 8ms | 53ms | 7x |
| 反序列化 | 0.7ms | 7ms | 10x |
| 体积 | 50MB | 50MB | — |

## 四、Arrow Flight：跨网络的高速数据传输

### 传统数据传输

```
JDBC / HTTP REST:
  Client → Server: SELECT * FROM orders (text SQL)
  Server → Client: 逐行序列化为 JSON/text → 网络 → 逐行解析为 Python 对象
  开销: 每行都要序列化+反序列化
```

### Arrow Flight

```
gRPC + Arrow Wire Protocol:
  Client → Server: FlightDescriptor (binary)
  Server → Client: Arrow RecordBatch 二进制流
  开销: 服务端内存中的 Arrow table 直接通过网络发送
        客户端直接映射到本地 Arrow table
```

速度差异来自两点：
1. **二进制 vs 文本** — Arrow 的二进制协议不需要 encode/decode
2. **列式流** — 网络层面也是列式传输，配合 TCP 窗口

## 五、C++ Compute Kernel

Arrow 的 `pyarrow.compute` 不是 Python 代码——它直接调用 C++ 的列式计算函数：

```python
import pyarrow.compute as pc

# 这些调用直接进 C++:
mask = pc.greater(table["amount"], 8000.0)  # C++ SIMD 比较
result = table.filter(mask)                   # C++ 位图过滤
stats = pc.mean(table["amount"])             # C++ 归约

# 全程不经过 Python GIL
```

### 实测 (100 万行)

| 操作 | Arrow C++ | Pandas | 倍数 |
|------|-----------|--------|------|
| 过滤 amount > 8000 | 4ms | 21ms | 5x |
| 8 项统计 (mean/std/min/max/quantiles) | 20ms | — | — |
| 条件表达式 + value_counts | 18ms | — | — |

## 六、Arrow 在数据栈中的位置

```
应用层:
  Pandas ←→ PyArrow Table ←→ Polars
                  ↕ (zero-copy IPC)
  DuckDB  ←→ PyArrow Table ←→ PySpark UDF
                  ↕ (Flight RPC)
  Ray Actor ←→  Arrow Table
                  ↕ (C Data Interface)
  C++ 代码可以读 Python 创建的 Arrow 内存

存储层:
  Parquet → 解码为 Arrow  → 内存列式 → 编码为 Lance
  MinIO/S3 → ↑ ParquetFile → Arrow → Lance.write ↓ → S3
```

**Pandas 2.0 默认用 PyArrow 做后端。Polars 原生就是 Arrow。DuckDB 内部是 Arrow 的 vector。Spark 3.x 的 PySpark UDF 用 Arrow 传数据。** 六大引擎里五个底层依赖 Arrow。

## 七、Arrow vs 其他内存格式

| | Arrow | Pandas (NumPy) | Pickle | JSON |
|--|-------|---------------|--------|------|
| 布局 | 列式 | 行式 | 任意 | 文本 |
| 跨语言 | ✅ C/Java/Rust/Go | ❌ Python | ❌ Python | ⚠️ 文本 |
| 零拷贝 IPC | ✅ | ❌ | ❌ | ❌ |
| 网络传输 | ✅ Flight | ❌ | ⚠️ | ✅ HTTP |
| 查询速度 | ✅ SIMD | ⚠️ | ❌ | ❌ |
| 适合 | 全栈数据交换 | Python 独享 | 临时存对象 | 外部 API |

## 八、什么时候直接用 Arrow

| 场景 | 不用 Arrow 的代价 |
|------|------------------|
| Python ↔ Java 传数据 | 不用 Arrow = 每次序列化/反序列化 |
| 微服务间传大数据 | 不用 Flight = JSON 慢了 100x |
| 多个分析库串联 | 不用 Arrow = 每个库各自 copy 一份 |
| C++ 加速 Python 计算 | 不用 Arrow Compute = 必须走 Numba/Cython |
