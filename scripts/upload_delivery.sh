#!/bin/sh
set -eu
[ "$#" -eq 4 ] || { echo "uso: $0 ARQUIVO YEAR WEEK DELIVERY_ID" >&2; exit 2; }
mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
target="local/landing/year=$2/week=$3/delivery=$4/data.csv"
if mc stat "$target" >/dev/null 2>&1; then
  echo "Landing imutável: $target já existe" >&2
  exit 1
fi
mc cp "/data/$1" "$target"
