#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Prints the release notes of one version: its section of CHANGELOG.md.
#
#   scripts/release-notes.sh <version> [changelog]
#
# The section starts at the line "## <version>" and ends before the next
# "## " heading. A leading "v" in the version is ignored, so a tag works too.
# Fails if the section is missing or has no text.
# release.yml uses it. Tested by scripts/test/release-notes.bats.
set -euo pipefail
version="${1:?usage: release-notes.sh <version> [changelog]}"
version="${version#v}"
changelog="${2:-$(dirname "$0")/../CHANGELOG.md}"
[ -f "$changelog" ] || { echo "release-notes.sh: no such file: $changelog" >&2; exit 1; }

# awk compares whole lines as strings, so dots in the version match only dots.
notes="$(awk -v heading="## $version" '
  $0 == heading { found = 1; next }
  found && /^## / { exit }
  found { print }
  END { if (!found) exit 3 }
' "$changelog")" || {
  rc=$?
  if [ "$rc" -eq 3 ]; then echo "release-notes.sh: $changelog has no section \"## $version\"" >&2
  else echo "release-notes.sh: could not read $changelog" >&2; fi
  exit 1
}
# $(...) already dropped the trailing blank lines. Drop the leading ones.
notes="$(printf '%s\n' "$notes" | sed '/./,$!d')"
[ -n "$notes" ] || { echo "release-notes.sh: the section \"## $version\" in $changelog is empty" >&2; exit 1; }
printf '%s\n' "$notes"
