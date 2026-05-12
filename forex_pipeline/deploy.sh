#!/bin/bash
set -e
DIR="$(cd "$(dirname "$0")" && pwd)"
VENV="$DIR/.venv"

echo "========================================"
echo " Forex Persistence Service"
echo "========================================"

echo "[1/4] Creating virtual environment..."
python3 -m venv "$VENV"
source "$VENV/bin/activate"



echo "[2/4] Installing dependencies..."
pip install --quiet --upgrade pip
pip install --quiet -r "$DIR/requirements.txt"

echo "[3/4] Running unit tests..."
cd "$DIR"
python -m pytest tests/ -v



echo "[4/4] Starting forex persistence service..."
python3 main.py

deactivate