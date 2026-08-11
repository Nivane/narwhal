.PHONY: help start stop status install verify rbac api examples clean

help: ## 显示帮助
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-16s\033[0m %s\n", $$1, $$2}'

# ── 服务 ──────────────────────────────────────────────────────────────

start: ## 启动 MinIO + Polaris
	docker compose up -d
	@echo "等待服务就绪..."
	@sleep 3
	@docker compose ps

stop: ## 停止所有服务
	docker compose down

status: ## 查看服务状态
	@docker compose ps
	@echo ""
	@curl -s http://localhost:8182/q/health | python3 -m json.tool 2>/dev/null || true

# ── 环境 ──────────────────────────────────────────────────────────────

install: ## 安装全部依赖
	uv sync --extra all

install-core: ## 只安装核心依赖
	uv sync

# ── 初始化 ──────────────────────────────────────────────────────────────

rbac: ## 初始化 RBAC 权限
	bash scripts/init_rbac.sh

# ── 验证 ──────────────────────────────────────────────────────────────

verify: ## 核心验证 (建表→写→查→快照)
	uv run python verify/verify.py

api: ## 探索全部 35 个 Polaris API
	uv run python verify/explore_api.py

all: start install rbac verify ## 一键: 启动→安装→RBAC→验证

# ── 引擎示例 ──────────────────────────────────────────────────────────

spark: ## Spark: SQL 窗口/流/ML
	uv run python engines/spark_unique.py

ray: ## Ray: Actor/ML/DAG
	uv run python engines/ray_unique.py

daft: ## Daft: 惰性/Rust/交互式
	uv run python engines/daft_unique.py

daft-mm: ## Daft: 多模态 (图片)
	uv run python engines/daft_multimodal.py

arrow: ## Arrow: Compute/Flight/IPC
	uv run python engines/arrow_unique.py

lance: ## Lance: 列索引/向量/upsert
	uv run python engines/lance_unique.py

engines: spark ray daft arrow lance ## 运行全部引擎示例
	@echo "✅ 全部引擎示例完成"

# ── 清理 ──────────────────────────────────────────────────────────────

clean: stop ## 停止服务并清理
	rm -rf .venv uv.lock jars/ .spark/
