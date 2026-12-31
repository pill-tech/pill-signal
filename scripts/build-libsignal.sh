#!/usr/bin/env bash
# Compiles libsignal_ffi.a from the pinned signalapp/libsignal source.
#
#   scripts/build-libsignal.sh [output-dir]      (default: .lib)
#
# Needs git, rustup or the Rust libsignal pins, a C/C++ compiler, cmake,
# protoc and libclang. Nothing prebuilt is ever downloaded.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=scripts/libsignal.env
. "$here/libsignal.env"

out="${1:-$here/../.lib}"
mkdir -p "$out"
out="$(cd "$out" && pwd)"

if [ -n "${LIBSIGNAL_SRC:-}" ]; then
  src="$LIBSIGNAL_SRC"
else
  # Several gigabytes by the end.
  tmp="$(mktemp -d)"
  trap 'rm -rf "$tmp"' EXIT
  src="$tmp/libsignal"
fi
if [ ! -d "$src/.git" ]; then
  git -c advice.detachedHead=false clone --quiet --depth 1 --branch "$LIBSIGNAL_TAG" "$LIBSIGNAL_REPO" "$src"
fi
got="$(git -C "$src" rev-parse HEAD)"
if [ "$got" != "$LIBSIGNAL_COMMIT" ]; then
  echo "error: $LIBSIGNAL_TAG is $got, expected $LIBSIGNAL_COMMIT" >&2
  exit 1
fi
if [ -n "$(git -C "$src" status --porcelain --untracked-files=no)" ]; then
  echo "error: $src has local changes" >&2
  exit 1
fi

cd "$src"
target_dir="${CARGO_TARGET_DIR:-$src/target}"
export CARGO_TARGET_DIR="$target_dir"
export CARGO_INCREMENTAL=0
export CARGO_PROFILE_RELEASE_DEBUG=0
SOURCE_DATE_EPOCH="$(git log -1 --format=%ct)"
export SOURCE_DATE_EPOCH
# No build path of this machine in the archive.
export RUSTFLAGS="${LIBSIGNAL_RUSTFLAGS:-} --remap-path-prefix=$src=/libsignal --remap-path-prefix=${CARGO_HOME:-$HOME/.cargo}=/cargo"
export CFLAGS="${CFLAGS:-} -ffile-prefix-map=$src=/libsignal -ffile-prefix-map=${CARGO_HOME:-$HOME/.cargo}=/cargo"
export CXXFLAGS="${CXXFLAGS:-} -ffile-prefix-map=$src=/libsignal -ffile-prefix-map=${CARGO_HOME:-$HOME/.cargo}=/cargo"

cargo build --locked --release -p libsignal-ffi --features log/release_max_level_info

lib="$target_dir/release/libsignal_ffi.a"
# The same two checks upstream's own release build makes.
if grep -aq -- '-LEVEL LOGS ENABLED' "$lib"; then
  echo "error: debug-level logs are compiled in" >&2
  exit 1
fi
if grep -aq -- 'ATTEST TEST-UTIL IS ENABLED' "$lib"; then
  echo "error: attestation test helpers are compiled in" >&2
  exit 1
fi

install -m 0644 "$lib" "$out/libsignal_ffi.a"
printf '%s %s\n' "$LIBSIGNAL_TAG" "$LIBSIGNAL_COMMIT" > "$out/libsignal.version"
if command -v sha256sum >/dev/null; then
  (cd "$out" && sha256sum libsignal_ffi.a)
else
  (cd "$out" && shasum -a 256 libsignal_ffi.a)
fi
