#!/usr/bin/env bash
# Run dbt with the settings from .env.
# dbt reads settings from environment variables, but it doesn't read .env by itself.
#
# Usage (from the repo root):
#   ./scripts/dbt.sh debug      # test the Snowflake connection
#   ./scripts/dbt.sh build      # run all models and tests

set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"

set -a                 # export every variable that .env sets
source "$ROOT/.env"
set +a

# Turn the key path into a full path, so dbt finds it from any folder.
export DBT_PRIVATE_KEY_PATH="$ROOT/$DBT_PRIVATE_KEY_PATH"

cd "$ROOT/dbt"
exec dbt "$@" --profiles-dir "$ROOT/dbt"
