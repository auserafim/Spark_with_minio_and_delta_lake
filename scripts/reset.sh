#!/bin/sh
set -eu
if [ -n "${POC_DOCKER_CONTEXT:-}" ]; then
  docker --context "$POC_DOCKER_CONTEXT" compose down -v --remove-orphans
else
  docker compose down -v --remove-orphans
fi
echo "Estado MinIO removido; execute 'make up'."
