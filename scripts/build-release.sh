#!/usr/bin/env bash
# Builds this machine's release archive:
#   scripts/build-release.sh <out-dir>
# -> <out-dir>/pill-signal_<version>_<os>_<arch>.tar.gz
#
# Linux builds in the pinned containers of build/linux.Dockerfile. A folder
# with a libsignal_ffi.a built before can be given as LIBSIGNAL_DIR; without
# it, libsignal is compiled from its pinned source here.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "${1:?out dir}"
out="$(cd "$1" && pwd)"
cd "$root"
version="$(scripts/version.sh)"
case "$(uname -s)" in Linux) os=linux ;; Darwin) os=darwin ;; *) echo "error: no release for $(uname -s)" >&2; exit 1 ;; esac
case "$(uname -m)" in x86_64) arch=x86_64 ;; arm64 | aarch64) arch=arm64 ;; *) echo "error: no release for $(uname -m)" >&2; exit 1 ;; esac

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
if [ "$os" = linux ]; then
  docker buildx build --file build/linux.Dockerfile --target binary --output "type=local,dest=$tmp" \
    ${LIBSIGNAL_DIR:+--build-context "libsignal=$LIBSIGNAL_DIR"} .
else
  [ -n "${LIBSIGNAL_DIR:-}" ] || scripts/build-libsignal.sh .lib
  scripts/build-binary.sh "$tmp/pill-signal"
fi

# The same commit gives the same archive: order, owner and times are fixed.
SOURCE_DATE_EPOCH="${SOURCE_DATE_EPOCH:-$(git log -1 --format=%ct)}" python3 -I - "$tmp/pill-signal" "$out/pill-signal_${version}_${os}_${arch}.tar.gz" <<'PY'
import gzip, os, sys, tarfile
binary, out = sys.argv[1:]
when = int(os.environ["SOURCE_DATE_EPOCH"])
with open(out, "wb") as raw, gzip.GzipFile("", "wb", 9, raw, mtime=when) as z, tarfile.open(fileobj=z, mode="w", format=tarfile.USTAR_FORMAT) as tar:
    top = tarfile.TarInfo("pill-signal")
    top.type, top.mode, top.mtime = tarfile.DIRTYPE, 0o755, when
    tar.addfile(top)
    for name, path, mode in [("LICENSE", "LICENSE", 0o644), ("README.md", "README.md", 0o644), ("SECURITY.md", "SECURITY.md", 0o644), ("pill-signal", binary, 0o755)]:
        info = tarfile.TarInfo("pill-signal/" + name)
        info.size, info.mode, info.mtime = os.path.getsize(path), mode, when
        with open(path, "rb") as f:
            tar.addfile(info, f)
PY
echo "$out/pill-signal_${version}_${os}_${arch}.tar.gz"
