#!/usr/bin/env bash
# setup.sh — One-command platform setup
# Run from the project root: bash scripts/setup.sh
# Prerequisites: Docker Desktop (16 GB RAM) + Ollama running on host

set -e
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; BLUE='\033[0;34m'; NC='\033[0m'
info()    { echo -e "${BLUE}[INFO]${NC} $1"; }
success() { echo -e "${GREEN}[OK]${NC}   $1"; }
warn()    { echo -e "${YELLOW}[WARN]${NC} $1"; }
die()     { echo -e "${RED}[FAIL]${NC} $1"; exit 1; }

echo ""
echo "  AI-Powered Self-Healing Data Platform — Setup"
echo "  ─────────────────────────────────────────────"
echo ""

# ── Preflight checks ──────────────────────────────────────────────────────────
info "Checking prerequisites..."

docker info &>/dev/null || die "Docker is not running. Start Docker Desktop first."
success "Docker is running"

docker compose version &>/dev/null || die "Docker Compose v2 not found."
success "Docker Compose v2 found"

curl -s http://localhost:11434/api/tags &>/dev/null || \
  warn "Ollama not reachable at :11434. AI features will not work until Ollama is started."

# ── Airflow stack ─────────────────────────────────────────────────────────────
info "Starting Airflow stack (postgres, redis, mailpit, streamlit)..."
docker compose up airflow-init --wait 2>/dev/null || docker compose up airflow-init
docker compose up -d
info "Waiting for Airflow to become healthy (~60s)..."
timeout 120 bash -c 'until curl -sf http://localhost:8080/health 2>/dev/null | grep -q "healthy"; do sleep 5; done' \
  || warn "Airflow healthcheck timed out — services may still be starting"
success "Airflow stack started"

# ── Lakehouse stack ───────────────────────────────────────────────────────────
info "Starting lakehouse stack (Spark, Iceberg, Nessie, MinIO, Amoro, Marquez)..."
docker compose -f docker-compose.lakehouse.yaml up -d
success "Lakehouse stack started"

# ── Database migrations ───────────────────────────────────────────────────────
info "Applying database migrations..."
PG=$(docker compose ps -q postgres)
[ -z "$PG" ] && die "PostgreSQL container not found. Is docker compose up?"

for sql_file in \
  sql/01_tables.sql \
  sql/02_self_healing_tables.sql \
  sql/02b_rag_tables.sql \
  sql/02c_knowledge_graph_tables.sql \
  sql/03_catalog_tables.sql \
  sql/04_chaos_tables.sql; do
  echo "  → $sql_file"
  docker exec -i "$PG" psql -U airflow -d airflow < "$sql_file" 2>&1 | grep -v "^NOTICE" || true
done
success "Migrations applied"

# ── Python dependencies ───────────────────────────────────────────────────────
if ! python -c "import psycopg2" &>/dev/null; then
  info "Installing Python dependencies..."
  pip install -q psycopg2-binary requests 2>/dev/null || warn "pip install failed — skipping"
fi

# ── Seed data ─────────────────────────────────────────────────────────────────
info "Seeding data catalog (5 datasets, 48 columns, 9 glossary terms)..."
python -m spark.catalog.seeder 2>/dev/null && success "Catalog seeded" || warn "Catalog seed failed — run: python -m spark.catalog.seeder"

info "Seeding SQL copilot examples..."
python spark/seed_examples.py 2>/dev/null && success "SQL examples seeded" || warn "Run manually: python spark/seed_examples.py"

info "Building RAG knowledge base (206 embeddings, 7 sources)..."
if curl -s http://localhost:11434/api/tags &>/dev/null; then
  python -m spark.rag.reindexer 2>/dev/null && success "RAG indexed" || warn "RAG index failed — run: python -m spark.rag.reindexer"
else
  warn "Skipping RAG indexing — Ollama not available. Run after starting Ollama: python -m spark.rag.reindexer"
fi

info "Setting up Nessie branches (main / dev / qa / prod)..."
python spark/nessie_workflow.py 2>/dev/null && success "Nessie branches created" || warn "Run manually: python spark/nessie_workflow.py"

# ── Summary ───────────────────────────────────────────────────────────────────
echo ""
echo "  ┌──────────────────────────────────────────────────────┐"
echo "  │  Setup complete. Open these URLs to verify:          │"
echo "  │                                                      │"
echo "  │  Streamlit UI  → http://localhost:8501               │"
echo "  │  Airflow       → http://localhost:8080  (admin/admin)│"
echo "  │  MinIO         → http://localhost:9001               │"
echo "  │  Amoro AMS     → http://localhost:1630               │"
echo "  │  Mailpit       → http://localhost:8025               │"
echo "  │  Marquez UI    → http://localhost:3000               │"
echo "  └──────────────────────────────────────────────────────┘"
echo ""
echo "  Demo batch (128 corruptions):"
echo "  curl -X POST http://localhost:8080/api/v2/dags/self_healing_synthea_basic/dagRuns \\"
echo "    -u admin:admin -H 'Content-Type: application/json' \\"
echo "    -d '{\"conf\": {\"batch_id\": \"batch_corrupt\"}}'"
echo ""
