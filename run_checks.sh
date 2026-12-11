#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

python3 -m compileall -q cri_stream_handoff_validator tests
python3 -m unittest discover -s tests -v
python3 -m cri_stream_handoff_validator acceptance \
  --strict \
  --output artifacts/cri-stream-handoff-report.json
