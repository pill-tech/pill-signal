#!/usr/bin/env bash
# What pill-signal promises never to do, checked in its source: run another
# program, listen for connections, or link a prebuilt libsignal.
set -euo pipefail
cd "$(dirname "$0")/.."
bad=0
no() {
  if grep -rnE "$1" --include='*.go' --exclude-dir=signaltest --exclude='*_test.go' cmd internal; then
    echo "error: $2" >&2
    bad=1
  fi
}
no '"os/exec"|syscall\.(Exec|ForkExec|StartProcess)|os\.StartProcess' "runs another program"
no 'net\.Listen|ListenAndServe|httptest|http\.Serve' "listens for connections"
no 'ReadReceptMessageForTimestamps|TypingMessage\(' "sends a read receipt or typing notice"
no 'internal/signaltest' "the test server is linked in"
if git rev-parse --git-dir >/dev/null 2>&1 && git ls-files | grep -E '\.(a|so|dylib|o)$'; then
  echo "error: a compiled file is checked in" >&2
  bad=1
fi
# libsignal must be the version signalmeow's bindings were made for.
. scripts/libsignal.env
go mod download go.mau.fi/mautrix-signal
dir="$(go list -m -f '{{.Dir}}' go.mau.fi/mautrix-signal)"
if ! grep -qF "const Version = \"$LIBSIGNAL_TAG\"" "$dir/pkg/libsignalgo/signalversion/"*.go; then
  echo "error: scripts/libsignal.env pins $LIBSIGNAL_TAG, signalmeow wants another" >&2
  bad=1
fi
exit "$bad"
