#!/bin/bash

echo "Starting TBD1..."

# Check if virtual environment exists, create if not
if [ ! -d ".venv" ]; then
    echo "Virtual environment not found. Creating..."
    python3 -m venv .venv
    if [ -f "requirements.txt" ]; then
        echo "Installing dependencies from requirements.txt..."
        source .venv/bin/activate
        pip install --upgrade pip
        pip install -r requirements.txt
        deactivate
    else
        echo "No requirements.txt found. Skipping dependencies installation."
    fi
fi

# Activate virtual environment
source .venv/bin/activate

# Run Python script in the background
python3 main.py

