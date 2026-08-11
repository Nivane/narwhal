"""
Polaris REST Catalog API 完整学习脚本
=====================================
遍历所有可用的 Polaris Management API + Iceberg REST Catalog API，
展示 request/response，帮你理解每个端点是干什么的。

运行方式:
    source .venv/bin/activate
    python explore_api.py

前置条件:
    docker compose up -d  # MinIO + Polaris 必须已启动
"""

import os
import sys
import json
import subprocess
import textwrap
from typing import Any

# ── 配置 ─────────────────────────────────────────────────────────────
POLARIS_HOST = "http://localhost:8181"
ROOT_CLIENT_ID = "root"
ROOT_CLIENT_SECRET = "s3cr3t"
CATALOG_NAME = "demo_catalog"

# ANSI 颜色
C_RESET = "\033[0m"
C_BOLD = "\033[1m"
C_DIM = "\033[2m"
C_GREEN = "\033[32m"
C_YELLOW = "\033[33m"
C_CYAN = "\033[36m"
C_BLUE = "\033[34m"
C_RED = "\033[31m"
C_MAGENTA = "\033[35m"


def get_token() -> str:
    """获取 root 的 OAuth token"""
    resp = subprocess.run([
        "curl", "-s",
        f"{POLARIS_HOST}/api/catalog/v1/oauth/tokens",
        "-d", "grant_type=client_credentials&"
              f"scope=PRINCIPAL_ROLE:ALL&"
              f"client_id={ROOT_CLIENT_ID}&"
              f"client_secret={ROOT_CLIENT_SECRET}",
    ], capture_output=True, text=True)
    return json.loads(resp.stdout)["access_token"]


def api(method: str, path: str, body: dict = None, expect_code: int = 200,
        content_type: str = "application/json") -> dict:
    """调用 Polaris API 并返回解析后的 JSON"""
    url = f"{POLARIS_HOST}{path}"
    curl_cmd = ["curl", "-s", "-w", "\n%{http_code}", "-X", method, url]

    if method != "GET" and content_type:
        curl_cmd += ["-H", f"Content-Type: {content_type}"]

    # 除了 oauth 之外，其他 API 需要 Bearer token
    if "oauth" not in path:
        token = get_token()
        curl_cmd += ["-H", f"Authorization: Bearer {token}"]

    if body:
        if content_type == "application/x-www-form-urlencoded":
            curl_cmd += ["-d", "&".join(f"{k}={v}" for k, v in body.items())]
        else:
            curl_cmd += ["-d", json.dumps(body)]

    result = subprocess.run(curl_cmd, capture_output=True, text=True)
    output = result.stdout.strip()

    # 分离 body 和 http_code
    parts = output.rsplit("\n", 1)
    if len(parts) == 2:
        resp_body, http_code = parts
    else:
        resp_body, http_code = parts[0], "???"

    try:
        parsed = json.loads(resp_body) if resp_body else {}
    except json.JSONDecodeError:
        parsed = {"_raw": resp_body}

    if not isinstance(parsed, dict):
        parsed = {"_raw": parsed}

    parsed["_http_code"] = int(http_code) if http_code.isdigit() else http_code
    return parsed


def section(title: str):
    """打印大标题"""
    print(f"\n{C_BOLD}{'=' * 64}{C_RESET}")
    print(f"{C_BOLD}  {title}{C_RESET}")
    print(f"{C_BOLD}{'=' * 64}{C_RESET}")


def step(num: int, method: str, path: str, description: str):
    """打印 API 调用标题"""
    print(f"\n{C_CYAN}-- [{num}] {method:<6} {path}{C_RESET}")
    print(f"{C_DIM}    {description}{C_RESET}")


def show(body: dict, key: str = None, max_items: int = 10):
    """格式化输出 API 响应"""
    if key and key in body:
        data = body[key]
    else:
        data = body

    # 只显示关键字段
    if isinstance(data, list):
        if not data:
            print(f"{C_DIM}    -> (empty list){C_RESET}")
            return
        for i, item in enumerate(data[:max_items]):
            item_str = json.dumps(item, ensure_ascii=False)
            if len(item_str) > 120:
                item_str = item_str[:117] + "..."
            print(f"{C_GREEN}    [{i}] {item_str}{C_RESET}")
        if len(data) > max_items:
            print(f"{C_DIM}    ... and {len(data) - max_items} more{C_RESET}")
    elif isinstance(data, dict):
        # 移除内部字段
        display = {k: v for k, v in data.items() if not k.startswith("_")}
        if not display:
            print(f"{C_DIM}    -> (empty object){C_RESET}")
            return
        for k, v in display.items():
            val_str = json.dumps(v, ensure_ascii=False)
            if len(val_str) > 100:
                val_str = val_str[:97] + "..."
            print(f"{C_GREEN}    {k}: {val_str}{C_RESET}")
    else:
        print(f"{C_GREEN}    {data}{C_RESET}")

    # 显示 HTTP 状态码
    code = body.get("_http_code", "?")
    color = C_GREEN if str(code).startswith("2") else C_RED
    print(f"{C_DIM}    HTTP: {color}{code}{C_RESET}")


def note(text: str):
    """打印注释"""
    print(f"{C_YELLOW}    ! {text}{C_RESET}")


def hr():
    print(f"{C_DIM}    {'-' * 56}{C_RESET}")


# ═══════════════════════════════════════════════════════════════════════
# MAIN
# ═══════════════════════════════════════════════════════════════════════

def main():
    print(f"{C_BOLD}+{'=' * 60}+{C_RESET}")
    print(f"{C_BOLD}|  Iceberg Polaris REST API - Complete Knowledge Map       |{C_RESET}")
    print(f"{C_BOLD}|  All Management API + Iceberg REST Catalog API            |{C_RESET}")
    print(f"{C_BOLD}+{'=' * 60}+{C_RESET}")

    print(f"\n{C_DIM}API has 2 categories:{C_RESET}")
    print(f"  {C_BOLD}1. Management API{C_RESET} - manage the service itself (catalogs, users, roles, permissions)")
    print(f"     prefix: {C_CYAN}/api/management/v1/{C_RESET}")
    print(f"  {C_BOLD}2. Iceberg REST Catalog API{C_RESET} - operate on Iceberg tables (create, write, query)")
    print(f"     prefix: {C_CYAN}/api/catalog/v1/{C_RESET}")

    # ───────────────────────────────────────────────────────────────
    # PART 1: Management API - Catalogs
    # ───────────────────────────────────────────────────────────────
    section("1. Management API - Catalog Management")
    print(f"{C_DIM}  Catalog is the 'container' for Iceberg tables. One catalog = one warehouse path.{C_RESET}")

    step(1, "GET", "/api/management/v1/catalogs",
         "List all registered catalogs")
    r = api("GET", "/api/management/v1/catalogs")
    show(r, "catalogs")

    step(2, "GET", f"/api/management/v1/catalogs/{CATALOG_NAME}",
         "Get details of a specific catalog")
    r = api("GET", f"/api/management/v1/catalogs/{CATALOG_NAME}")
    show(r)

    step(3, "POST", "/api/management/v1/catalogs",
         "Create a new catalog (specify type, storage location)")
    note("Showing request body structure, not actually creating")
    print(f"{C_MAGENTA}    Request body:{C_RESET}")
    print(f"""{C_GREEN}    {{
      "name": "my_new_catalog",
      "type": "INTERNAL",
      "properties": {{"default-base-location": "s3://bucket/path/"}},
      "storageConfigInfo": {{
        "storageType": "S3",
        "pathStyleAccess": true,
        "allowedLocations": ["s3://bucket/path/"]
      }}
    }}{C_RESET}""")

    step(4, "DELETE", f"/api/management/v1/catalogs/{CATALOG_NAME}",
         "Delete a catalog (irreversible! WARNING)")
    note("Dangerous operation, skipping")

    # ───────────────────────────────────────────────────────────────
    # PART 2: Management API - Principals
    # ───────────────────────────────────────────────────────────────
    section("2. Management API - Principal (User/Service Account) Management")
    print(f"{C_DIM}  Principal is an identity that accesses Polaris. Can be a human or a compute engine.{C_RESET}")

    step(5, "GET", "/api/management/v1/principals",
         "List all principals")
    r = api("GET", "/api/management/v1/principals")
    show(r, "principals")

    step(6, "GET", "/api/management/v1/principals/root",
         "Get root principal details")
    r = api("GET", "/api/management/v1/principals/root")
    show(r, "principal")

    step(7, "POST", "/api/management/v1/principals",
         "Create a new principal (generates clientId + clientSecret)")
    note("Creating test user 'api_learner', will clean up later")
    r = api("POST", "/api/management/v1/principals",
            {"name": "api_learner", "type": "service"})
    show(r)
    hr()

    step(8, "POST", "/api/management/v1/principals/root/credentials",
         "Rotate root credentials (generate new clientSecret)")
    note("Dangerous operation, skipping")

    step(9, "DELETE", "/api/management/v1/principals/api_learner",
         "Delete a principal")
    note("Cleaning up the test user, will recreate for RBAC demo")
    r = api("DELETE", "/api/management/v1/principals/api_learner")
    show(r)

    # ───────────────────────────────────────────────────────────────
    # PART 3: Management API - Principal Roles
    # ───────────────────────────────────────────────────────────────
    section("3. Management API - Principal Role Management")
    print(f"{C_DIM}  Principal Role is a collection of permissions, assigned to Principals.{C_RESET}")
    print(f"{C_DIM}  One Principal can have multiple Principal Roles.{C_RESET}")

    step(10, "GET", "/api/management/v1/principal-roles",
         "List all principal roles")
    r = api("GET", "/api/management/v1/principal-roles")
    show(r, "roles")

    step(11, "GET", "/api/management/v1/principal-roles/service_admin",
         "Get service_admin role details")
    r = api("GET", "/api/management/v1/principal-roles/service_admin")
    show(r)

    step(12, "POST", "/api/management/v1/principal-roles",
         "Create a new principal role")
    r = api("POST", "/api/management/v1/principal-roles",
            {"name": "api_learner_role"})
    show(r)

    step(13, "GET",
         f"/api/management/v1/principal-roles/service_admin/"
         f"catalog-roles/{CATALOG_NAME}",
         "List catalog roles assigned to a principal role on a catalog")
    r = api("GET",
           f"/api/management/v1/principal-roles/service_admin/"
           f"catalog-roles/{CATALOG_NAME}")
    show(r, "roles")

    step(14, "PUT",
         f"/api/management/v1/principal-roles/api_learner_role/"
         f"catalog-roles/{CATALOG_NAME}",
         "Assign a catalog role to a principal role")
    note("This 'grafts' catalog-level permissions onto the principal role")
    note(f"Assigning catalog_admin role to api_learner_role on {CATALOG_NAME}")
    r = api("PUT",
           f"/api/management/v1/principal-roles/api_learner_role/"
           f"catalog-roles/{CATALOG_NAME}",
           {"name": "catalog_admin"})
    show(r)

    # ───────────────────────────────────────────────────────────────
    # PART 4: Management API - Catalog Roles & Grants
    # ───────────────────────────────────────────────────────────────
    section("4. Management API - Catalog Role & Grant (Fine-grained Permissions)")
    print(f"{C_DIM}  Catalog Role defines permissions on a specific catalog.{C_RESET}")
    print(f"{C_DIM}  Grant is the smallest permission unit (e.g., CATALOG_MANAGE_CONTENT).{C_RESET}")

    step(15, "GET",
         f"/api/management/v1/catalogs/{CATALOG_NAME}/catalog-roles",
         f"List all catalog roles on {CATALOG_NAME}")
    r = api("GET", f"/api/management/v1/catalogs/{CATALOG_NAME}/catalog-roles")
    show(r, "roles")

    step(16, "GET",
         f"/api/management/v1/catalogs/{CATALOG_NAME}/catalog-roles/"
         f"catalog_admin/grants",
         "List grants (permissions) of catalog_admin role")
    r = api("GET",
           f"/api/management/v1/catalogs/{CATALOG_NAME}/catalog-roles/"
           f"catalog_admin/grants")
    show(r, "grants")
    note("Common Grant types:")
    note("  CATALOG_MANAGE_ACCESS  - manage access permissions")
    note("  CATALOG_MANAGE_METADATA - manage metadata")
    note("  CATALOG_MANAGE_CONTENT - manage table contents (create/write/drop tables)")
    note("  CATALOG_MANAGE_GRANTS  - manage grants themselves (super admin)")

    step(17, "POST",
         f"/api/management/v1/catalogs/{CATALOG_NAME}/catalog-roles",
         "Create a new catalog role")
    r = api("POST",
           f"/api/management/v1/catalogs/{CATALOG_NAME}/catalog-roles",
           {"name": "api_learner_catalog_role"})
    show(r)

    step(18, "PUT",
         f"/api/management/v1/catalogs/{CATALOG_NAME}/catalog-roles/"
         f"api_learner_catalog_role/grants",
         "Add a grant (permission) to a catalog role")
    note("Granting only CATALOG_MANAGE_CONTENT - can manage tables, cannot change permissions")
    r = api("PUT",
           f"/api/management/v1/catalogs/{CATALOG_NAME}/catalog-roles/"
           f"api_learner_catalog_role/grants",
           {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"})
    show(r)

    step(19, "GET",
         f"/api/management/v1/catalogs/{CATALOG_NAME}/catalog-roles/"
         f"api_learner_catalog_role/grants",
         "Verify the grant is applied")
    r = api("GET",
           f"/api/management/v1/catalogs/{CATALOG_NAME}/catalog-roles/"
           f"api_learner_catalog_role/grants")
    show(r, "grants")

    # ───────────────────────────────────────────────────────────────
    # PART 5: Iceberg REST Catalog API - OAuth & Config
    # ───────────────────────────────────────────────────────────────
    section("5. Iceberg REST Catalog API - Auth & Config")
    print(f"{C_DIM}  These are standard Iceberg REST Catalog protocol endpoints.{C_RESET}")
    print(f"{C_DIM}  Any Iceberg REST Catalog implementation (Polaris/Gravitino/custom) supports them.{C_RESET}")

    step(20, "POST", "/api/catalog/v1/oauth/tokens",
         "OAuth2 Token endpoint - the entry point for ALL subsequent API calls")
    r = api("POST", "/api/catalog/v1/oauth/tokens",
            {"grant_type": "client_credentials",
             "scope": "PRINCIPAL_ROLE:ALL",
             "client_id": ROOT_CLIENT_ID,
             "client_secret": ROOT_CLIENT_SECRET},
            content_type="application/x-www-form-urlencoded")
    token_value = r.get("access_token", "???")
    print(f"{C_GREEN}    access_token: {token_value[:40]}...{C_RESET}")
    print(f"{C_GREEN}    token_type: {r.get('token_type', 'N/A')}{C_RESET}")
    print(f"{C_GREEN}    expires_in: {r.get('expires_in', 'N/A')} seconds{C_RESET}")
    print(f"{C_DIM}    HTTP: {C_GREEN}{r.get('_http_code', '?')}{C_RESET}")

    step(21, "GET", "/api/catalog/v1/config",
         "Get catalog config (warehouse location, supported endpoints, etc.)")
    note("This endpoint requires a Bearer token + warehouse query param")
    r = api("GET", f"/api/catalog/v1/config?warehouse={CATALOG_NAME}")
    show(r)

    # ───────────────────────────────────────────────────────────────
    # PART 6: Iceberg REST Catalog API - Namespaces
    # ───────────────────────────────────────────────────────────────
    section("6. Iceberg REST Catalog API - Namespace (Database) Operations")
    print(f"{C_DIM}  Namespace is Iceberg's 'database', equivalent to Hive's database.{C_RESET}")

    TEST_NS = "api_learning_test"

    step(22, "GET",
         f"/api/catalog/v1/{CATALOG_NAME}/namespaces",
         "List all namespaces")
    r = api("GET", f"/api/catalog/v1/{CATALOG_NAME}/namespaces")
    show(r, "namespaces")

    step(23, "POST",
         f"/api/catalog/v1/{CATALOG_NAME}/namespaces",
         "Create a namespace")
    r = api("POST", f"/api/catalog/v1/{CATALOG_NAME}/namespaces",
            {"namespace": [TEST_NS], "properties": {"owner": "api_learner"}})
    show(r)

    step(24, "GET",
         f"/api/catalog/v1/{CATALOG_NAME}/namespaces/{TEST_NS}",
         "Get namespace details (properties, location)")
    r = api("GET",
           f"/api/catalog/v1/{CATALOG_NAME}/namespaces/{TEST_NS}")
    show(r)

    step(25, "POST",
         f"/api/catalog/v1/{CATALOG_NAME}/namespaces/{TEST_NS}/properties",
         "Update namespace properties")
    note("Can add custom metadata properties")
    r = api("POST",
           f"/api/catalog/v1/{CATALOG_NAME}/namespaces/{TEST_NS}/properties",
           {"removals": [], "updates": {"description": "API learning test namespace"}})
    show(r)

    # ───────────────────────────────────────────────────────────────
    # PART 7: Iceberg REST Catalog API - Tables
    # ───────────────────────────────────────────────────────────────
    section("7. Iceberg REST Catalog API - Table Operations")
    print(f"{C_DIM}  Core CRUD operations on Iceberg tables.{C_RESET}")

    step(26, "GET",
         f"/api/catalog/v1/{CATALOG_NAME}/namespaces/{TEST_NS}/tables",
         "List all tables in a namespace")
    r = api("GET",
           f"/api/catalog/v1/{CATALOG_NAME}/namespaces/{TEST_NS}/tables")
    show(r, "identifiers")

    step(27, "POST",
         f"/api/catalog/v1/{CATALOG_NAME}/namespaces/{TEST_NS}/tables",
         "Create an Iceberg table (define schema + partition + sort order)")
    note("This is the most complex request - defines the complete table structure")
    table_body = {
        "name": "test_table",
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {"id": 1, "name": "id", "type": "int", "required": False},
                {"id": 2, "name": "name", "type": "string", "required": False},
                {"id": 3, "name": "score", "type": "double", "required": False},
                {"id": 4, "name": "ts", "type": "timestamp", "required": False},
            ],
            "identifier-field-ids": [],
        },
        "partition-spec": {
            "spec-id": 0,
            "fields": [{
                "source-id": 4, "field-id": 1000,
                "transform": "day", "name": "ts_day",
            }],
        },
        "write-order": {
            "order-id": 0,
            "fields": [{"source-id": 1, "direction": "asc"}],
        },
        "stage-create": False,
        "properties": {"write.format.default": "parquet"},
    }
    print(f"{C_MAGENTA}    Request body:{C_RESET}")
    print(textwrap.indent(
        json.dumps(table_body, indent=2, ensure_ascii=False),
        "      "))
    r = api("POST",
           f"/api/catalog/v1/{CATALOG_NAME}/namespaces/{TEST_NS}/tables",
           table_body)
    show(r)

    step(28, "GET",
         f"/api/catalog/v1/{CATALOG_NAME}/namespaces/{TEST_NS}/tables",
         "List tables again - verify test_table was created")
    r = api("GET",
           f"/api/catalog/v1/{CATALOG_NAME}/namespaces/{TEST_NS}/tables")
    show(r, "identifiers")

    step(29, "GET",
         f"/api/catalog/v1/{CATALOG_NAME}/namespaces/{TEST_NS}/tables/"
         f"test_table",
         "Load full table metadata (schema, partition, snapshots, properties)")
    r = api("GET",
           f"/api/catalog/v1/{CATALOG_NAME}/namespaces/{TEST_NS}/tables/"
           f"test_table")
    for key in ["metadata-location", "metadata", "config"]:
        if key in r:
            show(r, key)

    step(30, "POST",
         f"/api/catalog/v1/{CATALOG_NAME}/namespaces/{TEST_NS}/tables/"
         f"test_table/metrics",
         "Commit table changes (metadata-only operation)")
    note("In production, PyIceberg/Spark calls this automatically after writing data")
    note("Requires a complete snapshot structure - skipping actual execution")

    step(31, "POST",
         f"/api/catalog/v1/{CATALOG_NAME}/namespaces/{TEST_NS}/tables/"
         f"test_table",
         "Update table properties (can update schema, properties, partition spec)")
    note("Used for schema evolution, property updates - skipping actual execution")

    step(32, "DELETE",
         f"/api/catalog/v1/{CATALOG_NAME}/namespaces/{TEST_NS}/tables/"
         f"test_table",
         "Drop table (all data + metadata permanently deleted)")
    r = api("DELETE",
           f"/api/catalog/v1/{CATALOG_NAME}/namespaces/{TEST_NS}/tables/"
           f"test_table")
    show(r)

    # ───────────────────────────────────────────────────────────────
    # PART 8: Cleanup
    # ───────────────────────────────────────────────────────────────
    section("8. Cleanup - Remove Test Resources")
    print(f"{C_DIM}  Deleting all test resources created during this session.{C_RESET}")

    step(33, "DELETE",
         f"/api/catalog/v1/{CATALOG_NAME}/namespaces/{TEST_NS}",
         "Delete namespace (must be empty, no tables)")
    r = api("DELETE",
           f"/api/catalog/v1/{CATALOG_NAME}/namespaces/{TEST_NS}")
    show(r)

    step(34, "DELETE",
         f"/api/management/v1/catalogs/{CATALOG_NAME}/catalog-roles/"
         f"api_learner_catalog_role",
         "Delete test catalog role")
    r = api("DELETE",
           f"/api/management/v1/catalogs/{CATALOG_NAME}/catalog-roles/"
           f"api_learner_catalog_role")
    show(r)

    step(35, "DELETE",
         "/api/management/v1/principal-roles/api_learner_role",
         "Delete test principal role")
    r = api("DELETE",
           "/api/management/v1/principal-roles/api_learner_role")
    show(r)

    # ───────────────────────────────────────────────────────────────
    # Summary
    # ───────────────────────────────────────────────────────────────
    section("API Complete Map Summary")

    summary = (
        f"\n{C_BOLD}  Polaris Complete API Map{C_RESET}\n"
        f"\n"
        f"{C_CYAN}  /api/management/v1/  --- Service Management Layer{C_RESET}\n"
        f"  |-- /catalogs                     CRUD: manage Iceberg Catalogs\n"
        f"  |   |-- /{{catalog}}/catalog-roles        CRUD: catalog-level roles\n"
        f"  |       |-- /{{role}}/grants               CRUD: role permissions\n"
        f"  |-- /principals                   CRUD: manage users/service accounts\n"
        f"  |   |-- /{{principal}}/principal-roles     assign Principal Role\n"
        f"  |   |-- /{{principal}}/credentials         rotate credentials\n"
        f"  |-- /principal-roles              CRUD: principal-level roles\n"
        f"      |-- /{{role}}/catalog-roles/{{catalog}} associate Catalog Role\n"
        f"\n"
        f"{C_CYAN}  /api/catalog/v1/  --- Iceberg Table Operations Layer (Standard REST Protocol){C_RESET}\n"
        f"  |-- /oauth/tokens                 OAuth2: obtain access token\n"
        f"  |-- /config                       get catalog configuration\n"
        f"  |-- /{{catalog}}/namespaces              CRUD: Namespace (database)\n"
        f"  |-- /{{ns}}/properties                     update namespace properties\n"
        f"  |-- /{{ns}}/tables                          CRUD: Iceberg tables\n"
        f"      |-- /{{table}}/metrics                  commit table changes\n"
        f"\n"
        f"{C_YELLOW}  RBAC Permission Model (top-down){C_RESET}\n"
        f"  Principal (user) -> Principal Role -> Catalog Role -> Grant (specific permission)\n"
    )
    print(summary)

    print(f"{C_GREEN}Covered {C_BOLD}35{C_RESET}{C_GREEN} API endpoints{C_RESET}")
    print(f"{C_DIM}  (some write operations are shown as structure reference only){C_RESET}\n")


if __name__ == "__main__":
    main()
