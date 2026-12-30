#!/usr/bin/env bash
# Runs the client matrix with compose.yaml. Usage: test/matrix/run.sh [suite[@sdk-version] ...]
# A suite is a language, with -grpc for the same tests over gRPC.
# Without arguments all suites run and RESULTS.md, LIMITATIONS.md and SURFACE.md are rewritten.
#
#   IMAGE=name          test this emulator image instead of building one from the sources
#   MATRIX_NO_BUILD=1   use the images as they are
#   MATRIX_TIMEOUT=300  seconds a suite may run
#   MATRIX_OUT=dir      where the logs and <suite>.xml go, default .cache/matrix/<run>
#   MATRIX_SUMMARY=file append a Markdown summary to this file
set -euo pipefail
cd "$(dirname "$0")/../.."
root=$PWD
run=gcs-matrix-$$
out=${MATRIX_OUT:-.cache/matrix/$run}
case $out in /*) echo "MATRIX_OUT must be relative to the repository" >&2; exit 2 ;; esac
mkdir -p "$out"

unset SDK_VERSION
compose() { docker compose --progress quiet -p "$run" -f "$root/test/matrix/compose.yaml" "$@"; }
build() { [ -n "${MATRIX_NO_BUILD:-}" ] || compose build --quiet "$@"; }

suites=("$@")
report=()
if [ ${#suites[@]} -eq 0 ]; then
  mapfile -t suites < <(compose config --services | grep -vx -e gcs -e fixtures | sort)
  report=(-write)
fi

cleanup() {
  local job children
  for job in $(jobs -p); do # interrupted: a suite must not start a container after the cleanup
    children=$(pgrep -P "$job" || true)
    # shellcheck disable=SC2086
    kill "$job" $children 2>/dev/null || true
  done
  compose down -v --remove-orphans --timeout 1 >/dev/null 2>&1 || true
}
services=$(compose config --services)
for s in "${suites[@]}"; do
  grep -qx "${s%%@*}" <<<"$services" || { echo "no suite named ${s%%@*}" >&2; exit 2; }
done
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
if [ -n "${IMAGE:-}" ]; then build fixtures; else build fixtures gcs; fi
compose up -d --no-build --wait gcs
compose run --rm -T --no-deps fixtures

suite() { # name[@version]
  local lang=${1%%@*}
  [ "$lang" = "$1" ] || export SDK_VERSION=${1#*@}
  build "$lang" </dev/null >&2 || { echo "@crash image build failed"; return; }
  timeout "${MATRIX_TIMEOUT:-300}" docker compose --progress quiet -p "$run" -f test/matrix/compose.yaml \
    run --rm -T --no-deps "$lang" </dev/null || echo "@crash exit $?"
}
for s in "${suites[@]}"; do
  suite "$s" >"$out/$s.log" 2>"$out/$s.err" &
done
wait
compose logs --no-color --no-log-prefix gcs >"$out/emulator.log" 2>&1

echo "logs and JUnit XML: $out"
MATRIX_NO_BUILD=1 test/matrix/report.sh "$out" "${report[@]}"
