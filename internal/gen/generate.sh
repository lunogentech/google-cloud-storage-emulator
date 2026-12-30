#!/bin/sh
# Generates the Storage API and the few common types it needs, to do without the large modules that have them.
set -eu
out=$1
mod=github.com/lunogentech/google-cloud-storage-emulator/internal/gen
files='google/storage/v2/storage.proto google/storage/control/v2/storage_control.proto google/iam/v1/iam_policy.proto
google/iam/v1/policy.proto google/iam/v1/options.proto google/longrunning/operations.proto google/type/date.proto
google/type/expr.proto google/type/interval.proto'
map=
for f in $files; do
	case $f in
	*/control/*) p=controlpb ;;
	google/storage/*) p=storagepb ;;
	google/iam/*) p=iampb ;;
	google/longrunning/*) p=longrunningpb ;;
	google/type/*) p=typepb/$(basename "$f" .proto) ;;
	esac
	map="$map --go_opt=M$f=$mod/$p --go-grpc_opt=M$f=$mod/$p"
done
mkdir -p "$out"
# shellcheck disable=SC2086
protoc -I. --go_out="$out" --go_opt=module=$mod --go-grpc_out="$out" --go-grpc_opt=module=$mod $map $files
