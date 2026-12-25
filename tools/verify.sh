#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

echo "== Swift toolchain =="
swift --version

echo "== Python hardening/parity script syntax =="
python3 -m py_compile \
  tools/parity_harness.py \
  tools/parity_matrix.py \
  tools/apply-transport-extraction.py \
  tools/apply-core-rate-limit-hardening.py \
  tools/prepare-hardening-candidate.py \
  tools/verify-hardening-source-state.py

echo "== Offline parity harness tests =="
python3 -B -m unittest discover -s tools -p test_parity_harness.py

echo "== Static hardening source state =="
python3 tools/verify-hardening-source-state.py

echo "== Package manifest =="
swift package dump-package >/dev/null

echo "== Build =="
swift build

echo "== Offline/default tests =="
swift test

echo "YFinanceKit verification passed"
