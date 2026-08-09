#!/bin/bash
# RBAC 初始化脚本：创建数据操作角色并授权
# 在 host 上运行（不是 Docker 内）
set -euo pipefail

POLARIS="http://localhost:8181"
CREDS="grant_type=client_credentials&scope=PRINCIPAL_ROLE:ALL&client_id=root&client_secret=s3cr3t"

echo "=== Getting root token ==="
TOKEN=$(curl -s "$POLARIS/api/catalog/v1/oauth/tokens" -d "$CREDS" \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")
echo "Token: ${TOKEN:0:30}..."

echo ""
echo "=== 1. Create principal role: data_engineer ==="
curl -s -X POST "$POLARIS/api/management/v1/principal-roles" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"data_engineer"}' > /dev/null
echo "OK"

echo "=== 2. Create catalog role: data_access ==="
curl -s -X POST "$POLARIS/api/management/v1/catalogs/demo_catalog/catalog-roles" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"data_access"}' > /dev/null
echo "OK"

echo "=== 3. Add grants to data_access ==="
for priv in CATALOG_MANAGE_CONTENT CATALOG_MANAGE_ACCESS CATALOG_MANAGE_METADATA; do
  echo -n "  + $priv ... "
  CODE=$(curl -s -o /dev/null -w "%{http_code}" -X PUT \
    "$POLARIS/api/management/v1/catalogs/demo_catalog/catalog-roles/data_access/grants" \
    -H "Authorization: Bearer $TOKEN" \
    -H "Content-Type: application/json" \
    -d "{\"type\":\"catalog\",\"privilege\":\"$priv\"}")
  echo "$CODE"
done

echo "=== 4. Assign catalog_role data_access -> principal_role data_engineer ==="
curl -s -X PUT \
  "$POLARIS/api/management/v1/principal-roles/data_engineer/catalog-roles/demo_catalog" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"data_access"}' > /dev/null
echo "OK"

echo "=== 5. Assign catalog_role data_access -> principal_role service_admin ==="
curl -s -X PUT \
  "$POLARIS/api/management/v1/principal-roles/service_admin/catalog-roles/demo_catalog" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"data_access"}' > /dev/null
echo "OK"

echo ""
echo "=== 6. Create data principal: spark_user ==="
RESP=$(curl -s -X POST "$POLARIS/api/management/v1/principals" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"spark_user","type":"service"}')
CLIENT_ID=$(echo "$RESP" | python3 -c "import sys,json; print(json.load(sys.stdin)['principal']['clientId'])")
CLIENT_SECRET=$(echo "$RESP" | python3 -c "import sys,json; print(json.load(sys.stdin)['credentials']['clientSecret'])")
echo "  clientId: $CLIENT_ID"
echo "  clientSecret: $CLIENT_SECRET"

echo "=== 7. Assign principal_role data_engineer -> principal spark_user ==="
curl -s -X PUT "$POLARIS/api/management/v1/principals/spark_user/principal-roles" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"data_engineer"}' > /dev/null
echo "OK"

echo ""
echo "═══════════════════════════════════════════"
echo "  RBAC 初始化完成"
echo ""
echo "  spark_user credentials:"
echo "    clientId:     $CLIENT_ID"
echo "    clientSecret: $CLIENT_SECRET"
echo ""
echo "  root 和 spark_user 都可以建表/写数据了"
echo "═══════════════════════════════════════════"
