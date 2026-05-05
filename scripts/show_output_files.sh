#!/usr/bin/env bash
set -euo pipefail

echo "Generated files:"
ls -lah output

echo
echo "Preview of the first generated CSV file:"
FIRST_FILE="$(find output -name 'tweets_*.csv' | sort | head -n 1)"
if [[ -n "${FIRST_FILE}" ]]; then
  echo "${FIRST_FILE}"
  head -n 10 "${FIRST_FILE}"
else
  echo "No generated files found yet."
fi
