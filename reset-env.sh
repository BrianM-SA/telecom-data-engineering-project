#!/bin/bash
set -e

echo "========================================"
echo " Environment Reset"
echo "========================================"

echo "[1/7] Stopping docker compose..."
sudo docker compose down || true

echo "[2/7] Removing wtc containers..."
sudo docker ps -aq --filter "name=wtc" | xargs -r sudo docker stop || true
sudo docker ps -aq --filter "name=wtc" | xargs -r sudo docker rm || true

echo "[3/7] Removing wtc images..."
sudo docker images | grep wtc | tr -s ' ' | cut -d' ' -f3 | xargs -r sudo docker rmi -f || true

echo "[4/7] Removing old volumes..."
sudo rm -rf ./volumes/data/redpanda || true
sudo rm -rf ./volumes/config/redpanda || true

echo "[5/7] Setting volume permissions..."

# Redpanda — runs as uid 101
for node in redpanda-0 redpanda-1 redpanda-2; do
  mkdir -p ./volumes/data/redpanda/$node
  mkdir -p ./volumes/config/redpanda/$node/etc/redpanda
  sudo chown -R 101:101 ./volumes/data/redpanda/$node
  sudo chown -R 101:101 ./volumes/config/redpanda/$node
done

# SFTP — runs as uid 1000, cdr_data home dir must be writable
mkdir -p ./volumes/data/sftp/home/cdr_data
sudo chown -R 1000:1000 ./volumes/data/sftp/
sudo chmod -R 755 ./volumes/data/sftp/

echo "[6/7] Starting environment..."
sleep 3
sudo docker compose up -d

if [ "$?" != "0" ]; then
  echo "ERROR: Failed to start all required containers"
  exit 1
fi

echo "Waiting for Redpanda to be healthy..."
for i in $(seq 1 30); do
  STATUS=$(sudo docker inspect --format='{{.State.Health.Status}}' redpanda-0 2>/dev/null || echo "unknown")
  if [ "$STATUS" = "healthy" ]; then
    echo "redpanda-0 is healthy"
    break
  fi
  echo "  waiting... ($i/30)"
  sleep 2
done

echo "[7/7] Creating Redpanda topics..."
sudo docker exec redpanda-0 rpk topic create cdr-data  --partitions 12 --replicas 3 2>/dev/null && echo "  created: cdr-data"  || echo "  exists:  cdr-data"
sudo docker exec redpanda-0 rpk topic create cdr-voice --partitions 12 --replicas 3 2>/dev/null && echo "  created: cdr-voice" || echo "  exists:  cdr-voice"


echo "Waiting for ScyllaDB to be ready..."
for i in $(seq 1 10); do
  if sudo docker exec scylladb cqlsh -e "describe keyspaces" > /dev/null 2>&1; then
    echo "ScyllaDB is ready"
    sudo docker cp tbd3/init.cql scylladb:/tmp/init.cql
    sudo docker exec scylladb cqlsh -f /tmp/init.cql
    echo "ScyllaDB schema applied ✅"
    break
  fi
  echo "  waiting... ($i/10)"
  sleep 5
done

echo ""
echo "========================================"
echo " Environment reset complete ✅"
echo " Redpanda topics: cdr-data, cdr-voice"
echo " SFTP:            localhost:10022"
echo " Postgres:        localhost:15432"
echo " Redpanda UI:     http://localhost:18084"
echo "========================================"

#########################
# Add your scripting here
#########################


echo "Fixing SFTP volume permissions..."
sudo mkdir -p ./volumes/data/sftp/home/cdr_data/upload
sudo chmod -R 777 ./volumes/data/sftp/home/cdr_data/

echo "Ready to start TBD1..."
