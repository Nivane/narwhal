# Narwhal

🐋 A local exploration environment for Apache Iceberg and Polaris

## What is Narwhal

Narwhal is a self-contained, hands-on environment for learning and validating the full Apache Iceberg + Polaris stack on a single machine. It goes from zero to a working end-to-end pipeline — Polaris REST Catalog, MinIO object storage, PyIceberg read/write, RBAC, and the complete Iceberg table lifecycle — with every step documented and every API call explained.

It is also a curated knowledge base covering catalog selection, Iceberg internals, production troubleshooting, and interview preparation, built from practical verification rather than secondhand summaries.

## Quick Start

```bash
# 1. Start services (MinIO + Polaris)
docker compose up -d

# 2. Install Python dependencies
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 3. Initialize RBAC
bash scripts/init_rbac.sh

# 4. End-to-end verification: create → write → query → snapshot
python verify.py

# 5. Explore all 35 API endpoints
python explore_api.py
```

## Architecture

```
 PyIceberg / Spark / Flink / Trino
        │                    │
   metadata (REST)    data (S3 API)
        │                    │
        ▼                    ▼
┌──────────────┐     ┌──────────────┐
│   Polaris     │     │    MinIO      │
│  (Catalog)    │     │  (Data Lake)  │
│              │     │              │
│ · table→path │     │ · parquet    │
│ · schema     │     │ · metadata   │
│ · RBAC       │     │ · manifest   │
│ · snapshot   │     │              │
└──────────────┘     └──────────────┘
```

Polaris stores pointers. MinIO stores data. The compute engine talks to both — metadata through Polaris, data files directly to MinIO.

## Project Structure

```
narwhal/
├── docker-compose.yml              # MinIO + Polaris + init containers
├── scripts/
│   ├── setup.sh                    # Docker-side: create bucket + catalog
│   └── init_rbac.sh                # Host-side: RBAC roles and grants
├── verify.py                       # Full Iceberg lifecycle verification
├── explore_api.py                  # All 35 Polaris API endpoints walkthrough
├── requirements.txt
├── docs/
│   ├── 01-iceberg-catalog-guide.md     # Catalog landscape — Polaris, HMS, Glue, Nessie, Unity
│   ├── 02-polaris-setup.md             # Setup walkthrough — architecture, config, verification
│   ├── 03-polaris-api-reference.md     # Every Polaris API with curl body format
│   ├── 04-rbac-guide.md                # RBAC model — Principal, Role, Grant, correct body format
│   ├── 05-troubleshooting.md           # 12 pitfalls from Docker pull to PyArrow type alignment
│   ├── 06-polaris-architecture.md      # Deep dive — binding, storage, multi-engine, persistence
│   ├── 07-iceberg-internals.md         # Iceberg internals — snapshot, schema evolution, partitioning, OCC
│   └── 08-production-and-interview.md  # Production issues + 4-tier interview question map
└── README.md
```

## Services

| Service | Port | Purpose |
|---------|------|---------|
| MinIO S3 API | 9000 | S3-compatible object storage |
| MinIO Console | 9001 | Web UI (minioadmin / minioadmin) |
| Polaris REST API | 8181 | Iceberg REST Catalog + Management API |
| Polaris Health | 8182 | Health endpoint `/q/health` |

## What You Can Do Here

| Goal | How |
|------|-----|
| Understand Iceberg table format | Run `verify.py` — watch metadata, manifest, parquet files appear in MinIO |
| Learn the Polaris API surface | Run `explore_api.py` — 35 endpoints, actual HTTP requests and responses |
| Debug RBAC permissions | Follow `docs/04-rbac-guide.md` — see why root gets 403 and how to fix it |
| Test multi-engine interop | Spark creates a table → PyIceberg writes → check via REST API |
| Prepare for interviews | Study `docs/08-production-and-interview.md` — 4 levels, 10 progressive questions |
| Troubleshoot production issues | Cross-reference `docs/05-troubleshooting.md` with real symptoms |

## Common Commands

```bash
# Service management
docker compose ps
docker compose logs -f polaris
docker compose down              # data lost (Polaris is in-memory)

# Verification
source .venv/bin/activate && python verify.py

# API learning
source .venv/bin/activate && python explore_api.py

# Manual API calls (after getting a token)
TOKEN=$(curl -s http://localhost:8181/api/catalog/v1/oauth/tokens \
  -d 'grant_type=client_credentials&scope=PRINCIPAL_ROLE:ALL&client_id=root&client_secret=s3cr3t' \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")

curl -s http://localhost:8181/api/management/v1/catalogs \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool
```

## Key Discoveries Documented Here

- **Polaris stores only a metadata-location string** — the full Iceberg metadata (schema, snapshots, manifests) lives in MinIO
- **Polaris RBAC is native and always-on** — `catalog_admin` role lacks `CATALOG_MANAGE_CONTENT` by default, so root cannot create tables until you grant it
- **PUT grants expect a single object, not an array** — `{"type":"catalog","privilege":"..."}` works; wrapping it in `{"grants":[...]}` silently fails
- **PyArrow S3FileSystem ignores standard AWS env vars** — S3 config must be passed through PyIceberg catalog properties
- **PyIceberg's auto-OAuth sends incompatible scopes** — use manual token acquisition with `PRINCIPAL_ROLE:ALL`
- **Create-table body format is strict** — `partition-spec` is an object, not an array; `write-order` not `sort-order`; `stage-create` cannot be omitted

## Prerequisites

- Docker Desktop (Apple Silicon native — `apache/polaris:1.7.0` is ARM64)
- Python 3.11+
- macOS / Linux / WSL2
