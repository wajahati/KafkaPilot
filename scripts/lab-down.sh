#!/usr/bin/env bash
# Stops the lab. Extra arguments go to "docker compose down" (see docs: --volumes also drops data).
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose down "$@"
