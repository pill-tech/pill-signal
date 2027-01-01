#!/usr/bin/env bash
# Puts the protoc and CMake that macOS builds of libsignal use in <dir>/bin:
#   scripts/macos-tools.sh <dir>
# Homebrew only has the latest of each. These are their projects' own release
# files, at one version and checked against its sum.
set -euo pipefail
dir="${1:?folder}"
mkdir -p "$dir"
cd "$dir"
fetch() {
  curl -fsSL --retry 3 -o "$1" "$2"
  echo "$3  $1" | shasum -a 256 -c - >&2
}
fetch protoc.zip https://github.com/protocolbuffers/protobuf/releases/download/v37.1/protoc-37.1-osx-universal_binary.zip \
  0dbf9dd5ff09718aff74085866efacea8b9ae96f529f6be077c5b34d339529f1
fetch cmake.tar.gz https://github.com/Kitware/CMake/releases/download/v4.5.2/cmake-4.5.2-macos-universal.tar.gz \
  55d0cc30ab949dfa074a84cce5b90b45554ed035e032cd6470bc8dae09e86778
unzip -qo protoc.zip
tar -xzf cmake.tar.gz
ln -sf ../cmake-4.5.2-macos-universal/CMake.app/Contents/bin/cmake bin/cmake
rm protoc.zip cmake.tar.gz
