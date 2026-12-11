#!/usr/bin/env bats
# SPDX-License-Identifier: Apache-2.0
# Tests for scripts/release-notes.sh: the notes of one version from CHANGELOG.md.

setup() {
  script="$BATS_TEST_DIRNAME/../release-notes.sh"
  changelog="$BATS_TEST_TMPDIR/CHANGELOG.md"
  cat > "$changelog" <<'EOF'
# Changelog

## Unreleased

- Something not released yet.

## 1.0.10

- Ten.

## 1.0.1

- First line of 1.0.1.

  More text of 1.0.1.

- Last line of 1.0.1.

## 1.0.0

## 0.9.0
- Nine.
EOF
}

@test "prints the section of the version, without the blank lines around it" {
  run bash "$script" 1.0.1 "$changelog"
  [ "$status" -eq 0 ]
  [ "${lines[0]}" = "- First line of 1.0.1." ]
  [ "${lines[${#lines[@]}-1]}" = "- Last line of 1.0.1." ]
  [[ "$output" == *"  More text of 1.0.1."* ]]
  [[ "$output" != *"Ten"* ]]
  [[ "$output" != *"## "* ]]
}

@test "a leading v is ignored, so a tag works" {
  run bash "$script" v1.0.10 "$changelog"
  [ "$status" -eq 0 ]
  [ "$output" = "- Ten." ]
}

@test "the version matches the whole heading, not a prefix or a pattern" {
  run bash "$script" 1.0 "$changelog"
  [ "$status" -ne 0 ]
  run bash "$script" "1.0.1." "$changelog"
  [ "$status" -ne 0 ]
  run bash "$script" "1x0x10" "$changelog"
  [ "$status" -ne 0 ]
}

@test "the last section ends at the end of the file" {
  run bash "$script" 0.9.0 "$changelog"
  [ "$status" -eq 0 ]
  [ "$output" = "- Nine." ]
}

@test "a missing version fails and says so" {
  run bash "$script" 2.0.0 "$changelog"
  [ "$status" -eq 1 ]
  [[ "$output" == *'no section "## 2.0.0"'* ]]
}

@test "an empty section fails and says so" {
  run bash "$script" 1.0.0 "$changelog"
  [ "$status" -eq 1 ]
  [[ "$output" == *'"## 1.0.0"'*"is empty"* ]]
}

@test "a missing changelog fails and says so" {
  run bash "$script" 1.0.1 "$BATS_TEST_TMPDIR/nope.md"
  [ "$status" -eq 1 ]
  [[ "$output" == *"no such file"* ]]
}

@test "without a file it reads the repository's CHANGELOG.md" {
  run bash "$script" 1.0.0
  [ "$status" -eq 0 ]
  [ -n "$output" ]
}

@test "no version is a usage error" {
  run bash "$script"
  [ "$status" -ne 0 ]
  [[ "$output" == *"usage"* ]]
}
