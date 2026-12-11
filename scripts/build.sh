#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Builds the release files into dist/:
#   sinc            one self-contained file (script + bundled share/ folder)
#   sinc.sha256     its checksum, which install.sh verifies
#   install.sh      the installer
#
# SINC_DIST_DIR=<folder> builds there instead (tests/test_install.py uses it).
# That folder must be new or empty: only dist/ is cleared first.
set -euo pipefail
cd "$(dirname "$0")/.."
version="$(cat VERSION)"
grep -q "^SINC_VERSION=\"$version\"$" sinc || { echo "VERSION ($version) and SINC_VERSION in sinc disagree" >&2; exit 1; }

dist="${SINC_DIST_DIR:-dist}"
if [ "$dist" = dist ]; then rm -rf dist
elif [ -n "$(ls -A "$dist" 2>/dev/null)" ]; then echo "SINC_DIST_DIR ($dist) is not empty" >&2; exit 1; fi
mkdir -p "$dist"
{
  cat sinc
  echo "__SINC_PAYLOAD__"
  # COPYFILE_DISABLE keeps macOS metadata files out of the archive.
  COPYFILE_DISABLE=1 tar -czf - -C share . | base64
} > "$dist/sinc"
chmod 755 "$dist/sinc"
cp install.sh "$dist/install.sh"

sha() { if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d' ' -f1; }
( cd "$dist" && printf '%s  sinc\n' "$(sha sinc)" > sinc.sha256 )

echo "Built $dist/ for sinc $version:"
ls -l "$dist"
