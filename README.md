# Iceberg + Polaris 本地验证环境

MacBook Pro M5 + Docker + MinIO + Apache Polaris + PyIceberg

## 快速开始

```bash
# 1. 启动服务
docker compose up -d

# 2. 安装 Python 依赖
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 3. 初始化 RBAC 权限
bash scripts/init_rbac.sh

# 4. 运行验证
python verify.py

# 5. 学习所有 API
python explore_api.py
```

## 项目结构

```
iceberg-polaris-demo/
├── docker-compose.yml        # MinIO + Polaris + 初始化容器
├── scripts/
│   ├── setup.sh              # Docker 内自动初始化（创建 bucket + catalog）
│   └── init_rbac.sh          # RBAC 权限配置（创建角色、授权）
├── verify.py                 # 端到端验证：建表→写数据→查询→快照
├── explore_api.py            # API 学习脚本：遍历全部 35 个端点
├── requirements.txt          # Python 依赖
├── docs/
│   ├── 01-iceberg-catalog-guide.md    # Iceberg Catalog 选型分析
│   ├── 02-polaris-setup.md            # Polaris 环境搭建完整过程
│   ├── 03-polaris-api-reference.md    # API 参考（curl 逐条命令）
│   ├── 04-rbac-guide.md               # RBAC 权限模型详解
│   └── 05-troubleshooting.md          # 踩坑记录与解决方案
└── README.md
```

## 服务端口

| 服务 | 端口 | 用途 |
|------|------|------|
| MinIO API | 9000 | S3 兼容存储 |
| MinIO Console | 9001 | Web 管理界面 (minioadmin/minioadmin) |
| Polaris API | 8181 | REST Catalog |
| Polaris Management | 8182 | 健康检查 /q/health |

## 常用命令

```bash
# 查看服务状态
docker compose ps

# 查看日志
docker compose logs -f polaris

# 停止服务（数据会丢失，Polaris 是内存模式）
docker compose down

# 停止并清理数据卷
docker compose down -v

# 重新运行验证
source .venv/bin/activate && python verify.py

# 逐条学习 API
source .venv/bin/activate && python explore_api.py
```
