#!/bin/bash
# deploy.sh - create venv, install deps, run tests, start service
set -e

DIR="$(cd "$(dirname "$0")" && pwd)"
VENV="$DIR/.venv"

echo "========================================"
echo " TBD1 - CDR SFTP to Redpanda"
echo "========================================"

rm -f cdr/cdr_data.csv cdr/cdr_voice.csv cdr/idx_data.dat
rm -f processed_files.txt

echo "[1/4] Creating virtual environment..."
python3 -m venv "$VENV"
source "$VENV/bin/activate"

echo "[2/4] Installing dependencies..."
pip install --quiet --upgrade pip
pip install --quiet -r "$DIR/requirements.txt"

echo "[3/4] Running unit tests..."
cd "$DIR"
python -m pytest tests/ -v

echo "[4/4] Creating Redpanda topics (if not exist)..."
docker exec redpanda-0 rpk topic create cdr-data  --partitions 12 --replicas 3 2>/dev/null || true
docker exec redpanda-0 rpk topic create cdr-voice --partitions 12 --replicas 3 2>/dev/null || true

echo "Starting TBD1..."
python main.py

deactivate
