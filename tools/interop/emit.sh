#!/usr/bin/env bash
# Runs the interop program against the packed library: writes the Hirsel
# fixtures into $1 and dumps every file listed in $1/foreign/list.txt.
set -euo pipefail

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
out=$(realpath -- "$1")
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT

source "$root/tools/stage-consumer.sh"
stage_consumer "$root" tools/interop "$scratch"
cd -- "$scratch"
hirsel run . --locked --set build.root_limit=1073741824 --dir "$out"
