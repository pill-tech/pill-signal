#!/usr/bin/env bash
# Prints the version the source says it is.
set -euo pipefail
sed -n 's/^var version = "\(.*\)"$/\1/p' "$(dirname "$0")/../cmd/pill-signal/main.go"
