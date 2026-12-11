#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Ververica GmbH
#
# sinc installer.
#
#   curl -fsSL https://github.com/sinchronia/sinchronia-cli/releases/latest/download/install.sh | sh
#
# It downloads the sinc command, checks it against the published checksum,
# puts it on your PATH and starts the Streamhouse with the demo loaded.
#
# Options (as environment variables, or flags when run from a file):
#   SINC_VERSION=1.0.0   --version 1.0.0   install a specific release
#   SINC_BIN_DIR=~/bin   --bin-dir ~/bin   where to put the command
#   SINC_NO_START=1      --no-start        install only, do not start anything
#
set -eu

REPO="${SINC_REPO:-sinchronia/sinchronia-cli}"           # the GitHub repository releases come from
VERSION="${SINC_VERSION:-latest}"
BIN_DIR="${SINC_BIN_DIR:-}"
NO_START="${SINC_NO_START:-0}"

say() { printf '%s\n' "$*"; }
die() { printf 'sinc install: %s\n' "$*" >&2; exit 1; }

while [ "$#" -gt 0 ]; do
  case "$1" in
    --version) VERSION="${2:-}"; shift 2 ;;
    --bin-dir) BIN_DIR="${2:-}"; shift 2 ;;
    --no-start) NO_START=1; shift ;;
    -h|--help) sed -n '5,16p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) die "Unknown option: $1" ;;
  esac
done

case "$(uname -s)" in
  Darwin|Linux) ;;
  *) die "sinc runs on macOS and Linux (on Windows, use WSL)." ;;
esac
command -v bash >/dev/null 2>&1 || die "bash is required."
command -v curl >/dev/null 2>&1 || die "curl is required."
command -v tar >/dev/null 2>&1 || die "tar is required."

if [ "$VERSION" = "latest" ]; then
  base="https://github.com/${REPO}/releases/latest/download"
else
  base="https://github.com/${REPO}/releases/download/v${VERSION#v}"
fi
base="${SINC_DOWNLOAD_BASE:-$base}"          # for mirrors and for testing

if [ -z "$BIN_DIR" ]; then
  if [ -d /usr/local/bin ] && [ -w /usr/local/bin ]; then BIN_DIR="/usr/local/bin"
  else BIN_DIR="$HOME/.local/bin"; fi
fi
mkdir -p "$BIN_DIR" || die "Cannot create $BIN_DIR"

tmp="$(mktemp -d 2>/dev/null || mktemp -d -t sinc)"
trap 'rm -rf "$tmp"' EXIT INT TERM

# Run from an unpacked project folder (./install.sh next to sinc and share/):
# install that copy, no download needed.
here=""
case "$0" in */install.sh|install.sh) here="$(cd "$(dirname "$0")" 2>/dev/null && pwd || true)" ;; esac
if [ -n "$here" ] && [ -f "$here/sinc" ] && [ -d "$here/share/demos" ] && [ -z "${SINC_DOWNLOAD_BASE:-}" ] && [ "$VERSION" = "latest" ]; then
  say "Installing sinc from this folder ..."
  { cat "$here/sinc"; echo "__SINC_PAYLOAD__"; COPYFILE_DISABLE=1 tar -czf - -C "$here/share" . | base64; } > "$tmp/sinc" \
    || die "Could not package the files in $here"
  how="from this folder"
else
  say "Downloading sinc (${VERSION}) ..."
  curl -fsSL "$base/sinc" -o "$tmp/sinc" || die "Could not download $base/sinc"
  curl -fsSL "$base/sinc.sha256" -o "$tmp/sinc.sha256" || die "Could not download the checksum."

  want="$(cut -d' ' -f1 < "$tmp/sinc.sha256")"
  if command -v shasum >/dev/null 2>&1; then got="$(shasum -a 256 "$tmp/sinc" | cut -d' ' -f1)"
  elif command -v sha256sum >/dev/null 2>&1; then got="$(sha256sum "$tmp/sinc" | cut -d' ' -f1)"
  else die "Need shasum or sha256sum to verify the download."; fi
  [ "$want" = "$got" ] || die "Checksum mismatch. The download is damaged or was tampered with. Nothing was installed."
  how="checksum verified"
fi

bash -n "$tmp/sinc" || die "The downloaded file is not a valid script. Nothing was installed."
chmod 755 "$tmp/sinc"
mv "$tmp/sinc" "$BIN_DIR/sinc" || die "Cannot write to $BIN_DIR. Try: SINC_BIN_DIR=\$HOME/.local/bin"
say "Installed $("$BIN_DIR/sinc" version | head -n 1 | tr -s ' ') to $BIN_DIR/sinc ($how)"

case ":$PATH:" in
  *":$BIN_DIR:"*) ;;
  *) say ""; say "Note: $BIN_DIR is not on your PATH. Add this line to your shell profile:"
     say "  export PATH=\"$BIN_DIR:\$PATH\"" ;;
esac

if ! command -v docker >/dev/null 2>&1; then
  say ""
  say "One thing is missing: Docker. Install it from https://docs.docker.com/get-docker/"
  say "Then run: sinc up --demo"
  exit 0
fi

if [ "$NO_START" = "1" ]; then
  say "Start your Streamhouse with: sinc up --demo"
  exit 0
fi

say ""
exec "$BIN_DIR/sinc" up --demo </dev/null
