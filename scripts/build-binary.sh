#!/usr/bin/env bash
# Builds the release binary for this machine: scripts/build-binary.sh <file>
set -euo pipefail
cd "$(dirname "$0")/.."
# shellcheck source=scripts/env.sh
. scripts/env.sh
go build -trimpath -buildvcs=false -ldflags "-s -w -buildid= ${EXTRA_LDFLAGS:-}" -o "${1:?output file}" ./cmd/pill-signal
