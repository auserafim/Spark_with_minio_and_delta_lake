#!/bin/sh
set -eu
dc() {
  if [ -n "${POC_DOCKER_CONTEXT:-}" ]; then docker --context "$POC_DOCKER_CONTEXT" compose "$@"; else docker compose "$@"; fi
}
run() {
  echo "=================================================="
  echo "$1"
  echo "=================================================="
  dc run --rm --entrypoint /bin/sh mc /scripts/upload_delivery.sh "$2" "$3" "$4" "$5"
  dc exec -T spark /opt/spark/bin/spark-submit /app/src/process_delivery.py "$3" "$4" "$5" "$2"
}
run "PASSO 1 — W01 DELIVERY 001" w01_v1.csv 2026 01 001
run "PASSO 2 — W02 DELIVERY 002" w02_v1.csv 2026 02 002
run "PASSO 3 — W01 DELIVERY 003 — REENVIO IDÊNTICO" w01_reenvio_igual.csv 2026 01 003
run "PASSO 4 — W01 DELIVERY 004 — CORREÇÃO" w01_v2_corrigido.csv 2026 01 004
run "PASSO 5 — W01 DELIVERY 005 — DELETE" w01_v3_delete.csv 2026 01 005
dc exec -T spark /opt/spark/bin/spark-submit /app/src/show_silver.py
