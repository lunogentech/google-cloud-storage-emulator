#!/usr/bin/env bash
# Runs the client matrix with compose.yaml. Usage: test/matrix/run.sh [suite[@sdk-version] ...]
# A suite is a language, with -grpc for the same tests over gRPC.
# Without arguments all suites run, also with the older versions in older.txt, and RESULTS.md,
# LIMITATIONS.md and SURFACE.md are rewritten. --list only prints the names of these suites.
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

unset SDK_VERSION
project=$run
compose() { docker compose --progress quiet -p "$project" -f "$root/test/matrix/compose.yaml" "$@"; }
build() { [ -n "${MATRIX_NO_BUILD:-}" ] || compose build --quiet "$@"; }

services=$(compose config --services)
all() {
  grep -vx -e gcs -e fixtures <<<"$services" | sort
  sed -n 's/^\([^# ][^ ]*\) .*/\1/p' test/matrix/older.txt
}
if [ "${1:-}" = --list ]; then all; exit; fi
suites=("$@")
report=()
if [ ${#suites[@]} -eq 0 ]; then
  mapfile -t suites < <(all)
  report=(-write)
fi

# A suite with a version gets its own emulator: all versions of a suite use the same bucket names.
projects=()
for i in "${!suites[@]}"; do
  case ${suites[i]} in
    *@*) projects[i]=$run-$i ;;
    *) projects[i]=$run ;;
  esac
done
mapfile -t emulators < <(printf '%s\n' "${projects[@]}" | sort -u)

cleanup() {
  local job children
  for job in $(jobs -p); do # interrupted: a suite must not start a container after the cleanup
    children=$(pgrep -P "$job" || true)
    # shellcheck disable=SC2086
    kill "$job" $children 2>/dev/null || true
  done
  local downs=()
  for project in "${emulators[@]}"; do
    compose down -v --remove-orphans --timeout 1 >/dev/null 2>&1 &
    downs+=($!)
  done
  wait "${downs[@]}" || true
}
for s in "${suites[@]}"; do
  grep -qx "${s%%@*}" <<<"$services" || { echo "no suite named ${s%%@*}" >&2; exit 2; }
done
mkdir -p "$out"
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
if [ -n "${IMAGE:-}" ]; then build fixtures; else build fixtures gcs; fi
for project in "${emulators[@]}"; do
  compose up -d --no-build --wait gcs
  compose run --rm -T --no-deps fixtures
done

suite() { # name[@version]
  local lang=${1%%@*}
  [ "$lang" = "$1" ] || export SDK_VERSION=${1#*@}
  build "$lang" </dev/null >&2 || { echo "@crash image build failed"; return; }
  timeout "${MATRIX_TIMEOUT:-300}" docker compose --progress quiet -p "$project" -f test/matrix/compose.yaml \
    run --rm -T --no-deps "$lang" </dev/null || echo "@crash exit $?"
}
for i in "${!suites[@]}"; do
  s=${suites[i]} project=${projects[i]}
  suite "$s" >"$out/$s.log" 2>"$out/$s.err" &
done
wait
for i in "${!suites[@]}"; do
  project=${projects[i]} log=emulator
  [ "$project" = "$run" ] || log=emulator-${suites[i]}
  compose logs --no-color --no-log-prefix gcs >"$out/$log.log" 2>&1
done

echo "logs and JUnit XML: $out"
MATRIX_NO_BUILD=1 test/matrix/report.sh "$out" "${report[@]}"
