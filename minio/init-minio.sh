#!/bin/sh
set -eu

echo "[minio-init] waiting for MinIO..."
until mc alias set local http://minio:9000 minioadmin minioadmin; do
  sleep 2
done

mc mb --ignore-existing local/lakehouse

for prefix in bronze silver gold warehouse; do
  mc mb --ignore-existing "local/lakehouse/${prefix}"
done

echo "[minio-init] bucket and prefixes initialized"
