#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TARGET_DIR="${1:-/workspace}"

if [[ ! -d "${TARGET_DIR}" ]]; then
  echo "ERROR: target directory ${TARGET_DIR} does not exist" >&2
  exit 1
fi

cp "${SCRIPT_DIR}/engine.py" "${TARGET_DIR}/engine.py"
echo "Applied reference solution to ${TARGET_DIR}/engine.py"
