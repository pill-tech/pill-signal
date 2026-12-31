#!/usr/bin/env bash
# Vets and tests with the race detector: scripts/test.sh [go test flags]
set -euo pipefail
cd "$(dirname "$0")/.."
# shellcheck source=scripts/env.sh
. scripts/env.sh
go vet ./...
# Three upstream packages are not watched themselves, for races of their own
# at the pinned versions that every test which connects would report:
#   exsync          Event.GetChan's readers store the same true under a read lock
#   signalmeow      StartReceiveLoops clears a channel variable its other
#                   goroutine may not have read yet
#   signalmeow/web  connectLoop clears a channel variable on its way out
# Everything of this module is watched, and so are the channels and locks it
# shares with them. Try without these whenever the pins move.
upstream=()
for pkg in go.mau.fi/util/exsync go.mau.fi/mautrix-signal/pkg/signalmeow go.mau.fi/mautrix-signal/pkg/signalmeow/web; do
  upstream+=("-gcflags=$pkg=-race=false")
done
go test -race "${upstream[@]}" -timeout 10m "$@" ./...
