#!/bin/bash
# deploy.sh - TBD3 Stream Processor
set -e

DIR="$(cd "$(dirname "$0")" && pwd)"
VENV="$DIR/.venv"

echo "========================================"
echo " TBD3 - CDR Stream Processor"
echo "========================================"

echo "[1/5] Creating virtual environment..."
python3 -m venv "$VENV"
source "$VENV/bin/activate"

echo "[2/5] Installing dependencies..."
pip install --quiet --upgrade pip
pip install --quiet -r "$DIR/requirements.txt"

echo "[3/5] Running unit tests..."
cd "$DIR"
python -m pytest tests/ -v

echo "[4/5] Initialising ScyllaDB schema..."
# Wait for ScyllaDB to be ready then apply schema
for i in $(seq 1 20); do
  if cqlsh localhost 9042 -e "describe keyspaces" > /dev/null 2>&1; then
    echo "    ScyllaDB is ready"
    break
  fi
  echo "    Waiting for ScyllaDB... ($i/20)"
  sleep 5
done
cqlsh localhost 9042 -f "$DIR/../tbd4/init.cql" && echo "    Schema applied ✅" || echo "    Schema may already exist, continuing..."

echo "[5/5] Starting stream processor..."
python3 main.py

deactivate
