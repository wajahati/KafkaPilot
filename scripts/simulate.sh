#!/usr/bin/env bash
# Usage: scripts/simulate.sh <scenario>   (no argument lists them)
set -euo pipefail
cd "$(dirname "$0")/.."
exec dotnet run --project src/KafkaPilot.FailureSimulator -- "$@"
