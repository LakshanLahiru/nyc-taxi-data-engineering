#!/usr/bin/env bash

set -e

echo "Starting Task 1 setup..."

VENV_DIR="venv"
if [ ! -d "$VENV_DIR" ]; then
    echo "Creating Python virtual environment in './$VENV_DIR'..."
    python3 -m venv "$VENV_DIR" 2>/dev/null || python -m venv "$VENV_DIR"
    echo "Virtual environment created."
else
    echo "Virtual environment './$VENV_DIR' already exists."
fi

if [ -f "$VENV_DIR/Scripts/activate" ]; then
    source "$VENV_DIR/Scripts/activate"
elif [ -f "$VENV_DIR/bin/activate" ]; then
    source "$VENV_DIR/bin/activate"
fi

echo "Upgrading pip and installing dependencies from requirements.txt..."
python -m pip install --upgrade pip || python3 -m pip install --upgrade pip || true
if [ -f "requirements.txt" ]; then
    pip install -r requirements.txt
    echo "Dependencies installed successfully."
else
    echo "requirements.txt not found. Skipping pip install."
fi

CONTAINER_NAME="taxi_postgres"
DB_NAME="taxidb"
DB_USER="postgres"
DB_PASS="postgres"
DB_PORT="5432"

echo "Setting up PostgreSQL Docker container ('$CONTAINER_NAME')..."

if command -v docker &> /dev/null && docker info > /dev/null 2>&1; then
    IS_CREATED=$(docker ps -a --format '{{.Names}}' | grep -x "$CONTAINER_NAME" || true)
    IS_RUNNING=$(docker ps --format '{{.Names}}' | grep -x "$CONTAINER_NAME" || true)

    if [ -n "$IS_RUNNING" ]; then
        echo "Docker container '$CONTAINER_NAME' is already running on port $DB_PORT."
    elif [ -n "$IS_CREATED" ]; then
        echo "Starting existing Docker container '$CONTAINER_NAME'..."
        docker start "$CONTAINER_NAME"
        echo "Container started."
    else
        echo "Launching new PostgreSQL Docker container..."
        docker run -d \
            --name "$CONTAINER_NAME" \
            -e POSTGRES_DB="$DB_NAME" \
            -e POSTGRES_USER="$DB_USER" \
            -e POSTGRES_PASSWORD="$DB_PASS" \
            -p "$DB_PORT":5432 \
            postgres:15-alpine
        echo "Container launched on port $DB_PORT."
    fi
else
    echo "Warning: Docker Desktop engine is not running."
    echo "Please start Docker Desktop and run ./setup.sh again."
fi

DATA_DIR="data"
mkdir -p "$DATA_DIR"

URL_JAN="https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-01.parquet"
URL_FEB="https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-02.parquet"

FILE_JAN="$DATA_DIR/yellow_tripdata_2023-01.parquet"
FILE_FEB="$DATA_DIR/yellow_tripdata_2023-02.parquet"

echo "Downloading NYC Taxi Data files..."

download_file() {
    local url=$1
    local dest=$2
    if [ ! -f "$dest" ]; then
        echo "Downloading $url ..."
        if command -v curl &> /dev/null; then
            curl -sSL "$url" -o "$dest"
        elif command -v wget &> /dev/null; then
            wget -q "$url" -O "$dest"
        else
            echo "Error: Neither curl nor wget found in PATH."
            exit 1
        fi
        echo "Saved to $dest"
    else
        echo "File $dest already exists. Skipping download."
    fi
}

download_file "$URL_JAN" "$FILE_JAN"
download_file "$URL_FEB" "$FILE_FEB"

echo "Task 1 setup complete."
