#!/bin/sh
set -e

echo "═══════════════════════════════════"
echo "  Polaris Setup — 初始化 Catalog"
echo "═══════════════════════════════════"

# ── 1. 获取 OAuth token ───────────────────────────────────
echo ""
echo "[1/2] 获取 Polaris 访问 token..."

TOKEN_RESP=$(curl -s http://polaris:8181/api/catalog/v1/oauth/tokens \
  -d "grant_type=client_credentials&scope=PRINCIPAL_ROLE:ALL&client_id=root&client_secret=s3cr3t")

TOKEN=$(echo "$TOKEN_RESP" | grep -o '"access_token":"[^"]*"' | cut -d'"' -f4)

if [ -z "$TOKEN" ]; then
  echo "  ❌ 获取 token 失败: $TOKEN_RESP"
  exit 1
fi
echo "  ✅ Token: ${TOKEN:0:20}..."

# ── 2. 创建 Iceberg Catalog ────────────────────────────────
echo ""
echo "[2/2] 创建 Iceberg Catalog 'demo_catalog'..."

# 检查是否已存在
EXISTING=$(curl -s http://polaris:8181/api/management/v1/catalogs \
  -H "Authorization: Bearer $TOKEN" | grep -o '"name":"demo_catalog"' || true)

if [ -n "$EXISTING" ]; then
  echo "  ℹ️  Catalog 已存在，跳过创建"
else
  curl -s -X POST http://polaris:8181/api/management/v1/catalogs \
    -H "Authorization: Bearer $TOKEN" \
    -H "Content-Type: application/json" \
    -d '{
      "name": "demo_catalog",
      "type": "INTERNAL",
      "properties": {
        "default-base-location": "s3://iceberg-warehouse/demo/"
      },
      "storageConfigInfo": {
        "storageType": "S3",
        "pathStyleAccess": true,
        "allowedLocations": ["s3://iceberg-warehouse/demo/"]
      }
    }' > /dev/null
  echo "  ✅ Catalog 创建成功"
fi

# 验证
echo ""
VERIFY=$(curl -s http://polaris:8181/api/management/v1/catalogs \
  -H "Authorization: Bearer $TOKEN")
echo "  已注册 Catalog:"
echo "$VERIFY" | grep -o '"name":"[^"]*"' | while read -r line; do
  name=$(echo "$line" | cut -d'"' -f4)
  echo "    📋 $name"
done

echo ""
echo "═══════════════════════════════════"
echo "  ✅ 初始化完成"
echo "═══════════════════════════════════"
