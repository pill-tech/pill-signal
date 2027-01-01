#!/usr/bin/env bash
# Vets and tests with the race detector: scripts/test.sh [go test flags]
set -euo pipefail
cd "$(dirname "$0")/.."
# shellcheck source=scripts/env.sh
. scripts/env.sh
go vet ./...
# Three upstream packages are not watched themselves, for races of their own
# at the pinned versions that tests which connect report, the first in most
# runs and the others now and again:
#   exsync          Event.GetChan's readers store the same true under a read lock
#   signalmeow      StartReceiveLoops clears a channel variable its other
#                   goroutine may not have read yet
#   signalmeow/web  connectLoop clears a channel variable on its way out
# Everything of this module is watched, and so are the channels and locks it
# shares with them. What this cannot see is a race between this module and one
# of these three over a plain field, as a race is only seen when both sides are
# watched: so do not read fields of signalmeow.Client.Store here that
# signalmeow writes while connected. Try without these whenever the pins move,
# one at a time and with -count=2. Last tried on 2027-01-01, when all three were
# still reported and upstream's main had no fix for any.
upstream=()
for pkg in go.mau.fi/util/exsync go.mau.fi/mautrix-signal/pkg/signalmeow go.mau.fi/mautrix-signal/pkg/signalmeow/web; do
  upstream+=("-gcflags=$pkg=-race=false")
done
# A package that is not watched is compiled to allocate small objects by a
# shortcut that does not tell the race detector (cmd/compile's ssagen,
# sizeSpecializedMallocEnabled). It would then see races between an object and
# whatever had its address before, now and again. So: no shortcut in tests.
export GOEXPERIMENT="${GOEXPERIMENT:+$GOEXPERIMENT,}nosizespecializedmalloc"
go test -race "${upstream[@]}" -timeout 10m "$@" ./...
