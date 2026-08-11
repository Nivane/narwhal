#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"

echo "═══════════════════════════════════════════════"
echo "  🧊 Iceberg + Polaris 本地验证"
echo "  (MacBook Pro M5 / Apple Silicon)"
echo "═══════════════════════════════════════════════"

# ── 启动服务 ─────────────────────────────────────────────
echo ""
echo "🐳 [1/3] 启动 MinIO + Polaris..."
docker compose down -v 2>/dev/null || true
docker compose up -d

echo "   ⏳ 等待初始化完成..."
# 等 setup 容器跑完
SECONDS=0
while ! docker compose logs setup 2>/dev/null | grep -q "初始化完成"; do
  sleep 1
  if [ $SECONDS -gt 60 ]; then
    echo "   ⚠️ 超时，查看日志: docker compose logs setup"
    break
  fi
done
echo "   ✅ 服务就绪"

# ── 安装 Python 依赖 ─────────────────────────────────────
echo ""
echo "🐍 [2/3] 安装 Python 依赖 (uv)..."
if ! command -v uv &> /dev/null; then
  echo "   ❌ 请先安装 uv: brew install uv 或 curl -LsSf https://astral.sh/uv/install.sh | sh"
  exit 1
fi
uv sync --extra all -q
echo "   ✅ 依赖就绪"

# ── 验证 ─────────────────────────────────────────────────
echo ""
echo "🚀 [3/3] 运行验证..."
uv run python verify.py

echo ""
echo "═══ 命令备忘 ═══"
echo "  重跑验证:  uv run python verify.py"
echo "  引擎示例:  uv run python examples/spark_unique.py"
echo "  停止服务:  docker compose down"
echo "  查看日志:  docker compose logs -f polaris"
echo "  MinIO:     http://localhost:9001 (minioadmin/minioadmin)"
echo "  Polaris:   http://localhost:8182/q/health"
