# shellcheck shell=bash
# Sourced, sets what go needs to build pill-signal: FTS5 in SQLite, no SQLite
# extensions loaded at run time, and libsignal_ffi.a from .lib, where
# scripts/build-libsignal.sh puts it. Source it from the repository's folder.
export CGO_ENABLED=1
export GOFLAGS="${GOFLAGS:+$GOFLAGS }-tags=sqlite_fts5,sqlite_omit_load_extension${EXTRA_TAGS:+,$EXTRA_TAGS}"
export CGO_LDFLAGS="-L${LIBSIGNAL_DIR:-$PWD/.lib}${CGO_LDFLAGS:+ $CGO_LDFLAGS}"
if [ "$(uname -s)" = Darwin ]; then
  export MACOSX_DEPLOYMENT_TARGET="${MACOSX_DEPLOYMENT_TARGET:-13.0}"
  export CGO_LDFLAGS="$CGO_LDFLAGS -framework Security -framework CoreFoundation -framework SystemConfiguration"
fi
