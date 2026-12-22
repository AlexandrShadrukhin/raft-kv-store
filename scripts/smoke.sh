#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose up -d --build
python3 scripts/experiments.py --mode smoke "$@"
