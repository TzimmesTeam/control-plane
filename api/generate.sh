#!/bin/sh
set -eu
cd "$(dirname "$0")"
proto=zimmes/snapshots/v1/snapshot.proto
for repo in control-plane data-prep; do
  target="../../$repo"
  module="github.com/TzimmesTeam/$repo"
  grep -qx "module $module" "$target/go.mod"
  opts="module=$module,M$proto=$module/internal/snapshotv1"
  protoc --go_out="$target" --go_opt="$opts" --go-grpc_out="$target" --go-grpc_opt="$opts" "$proto"
done
