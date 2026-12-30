#!/usr/bin/env bash
# Reports on the logs in a directory below the repository: test/matrix/report.sh <dir> [-write]
# Writes <suite>.xml next to them and, with MATRIX_SUMMARY=file, appends a Markdown summary.
set -euo pipefail
cd "$(dirname "$0")/../.."
dir=${1%/}
shift
args=(-logs "$dir" "$@")
if [ -n "${MATRIX_SUMMARY:-}" ]; then args+=(-summary "$dir/summary.md"); fi
[ -n "${MATRIX_NO_BUILD:-}" ] || docker build -q -t gcs-matrix-report test/matrix/report >/dev/null
code=0
docker run --rm --network none -u "$(id -u):$(id -g)" -v "$PWD/test/matrix:/src/test/matrix" -v "$PWD/$dir:/src/$dir" \
  gcs-matrix-report "${args[@]}" || code=$?
if [ -n "${MATRIX_SUMMARY:-}" ] && [ -f "$dir/summary.md" ]; then cat "$dir/summary.md" >>"$MATRIX_SUMMARY"; fi
exit "$code"
