#!/bin/sh
set -eu

ENDPOINT="${MINIO_ENDPOINT:-http://minio:9000}"
USER="${MINIO_ROOT_USER:-aegisc2_minio}"
PASS="${MINIO_ROOT_PASSWORD:-aegisc2_minio_dev_2026}"
BUCKET="${MINIO_BUCKET:-aegisc2-lakehouse}"

echo "[minio-init] Configuring alias for ${ENDPOINT}..."
mc alias set aegis "${ENDPOINT}" "${USER}" "${PASS}"

echo "[minio-init] Ensuring Lakehouse bucket '${BUCKET}' exists..."
mc mb --ignore-existing "aegis/${BUCKET}"

echo "[minio-init] Initializing canonical Lakehouse directory prefixes..."
printf "" | mc pipe "aegis/${BUCKET}/flink-checkpoints/.keep"
printf "" | mc pipe "aegis/${BUCKET}/warehouse/aegisc2/telemetry_archive/.keep"
printf "" | mc pipe "aegis/${BUCKET}/warehouse/aegisc2/daily_mission_kpis/.keep"

echo "[minio-init] Registering UNCLASSIFIED prefix-isolation IAM policy..."
mc admin policy create aegis unclassified-lakehouse-reader /scripts/unclassified-reader-policy.json || true

echo "[minio-init] MinIO Lakehouse bootstrap complete."
mc ls "aegis/${BUCKET}"
