#!/usr/bin/env bash
# Checks release archives: scripts/check-archives.sh <version> <dir> [target…]
# Targets default to all four a release has. With SHA256SUMS.txt in the
# folder, every archive must match it and it must list nothing else.
set -euo pipefail
export LC_ALL=C
version="${1:?version}"
dir="${2:?dir}"
shift 2
[ $# -gt 0 ] || set -- darwin_arm64 darwin_x86_64 linux_arm64 linux_x86_64
cd "$dir"
fail() { echo "error: $*" >&2; exit 1; }

want="$(for t in "$@"; do echo "pill-signal_${version}_$t.tar.gz"; done | sort)"
got="$(find . -maxdepth 1 -name '*.tar.gz' | sed 's#^\./##' | sort)"
[ "$got" = "$want" ] || fail "archives are: $got"
if [ -e SHA256SUMS.txt ]; then
  [ "$(awk '{print $2}' SHA256SUMS.txt | sort)" = "$want" ] || fail "SHA256SUMS.txt lists other files"
  sha256sum -c SHA256SUMS.txt
fi

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
host="$(uname -s | tr '[:upper:]' '[:lower:]')_$(uname -m | sed 's/aarch64/arm64/')"
for t in "$@"; do
  f="pill-signal_${version}_$t.tar.gz"
  [ "$(tar -tzf "$f" | sed 's#/$##' | sort | tr '\n' ' ')" = "pill-signal pill-signal/LICENSE pill-signal/README.md pill-signal/SECURITY.md pill-signal/pill-signal " ] ||
    fail "$f holds: $(tar -tzf "$f")"
  mkdir "$tmp/$t"
  tar -C "$tmp/$t" -xzf "$f"
  bin="$tmp/$t/pill-signal/pill-signal"
  [ -x "$bin" ] || fail "$f: the program cannot be run"
  kind="$(file -b "$bin")"
  case "$t" in
    linux_x86_64) [[ $kind == ELF*x86-64*"statically linked"* ]] ;;
    linux_arm64) [[ $kind == ELF*aarch64*"statically linked"* ]] ;;
    darwin_arm64) [[ $kind == Mach-O*arm64* ]] ;;
    darwin_x86_64) [[ $kind == Mach-O*x86_64* ]] ;;
    *) fail "unknown target $t" ;;
  esac || fail "$f holds: $kind"
  if [ "$t" = "$host" ]; then
    [ "$("$bin" --version)" = "$version" ] || fail "$f says it is $("$bin" --version)"
    # Reaches SQLite with FTS5 and libsignal, not only the first lines of main.
    "$bin" --store "$tmp/store" --json auth status | grep -q '"authenticated":false' || fail "$f does not run"
  fi
  echo "$f: $kind"
done
echo "archives OK"
