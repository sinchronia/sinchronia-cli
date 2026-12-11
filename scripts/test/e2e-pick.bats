#!/usr/bin/env bats
# SPDX-License-Identifier: Apache-2.0
# Tests for scripts/e2e-pick.sh: which demos the end-to-end test runs for a change.
# Each test makes one change in a small throwaway git repository shaped like sinc's.

setup() {
  repo="$BATS_TEST_TMPDIR/repo"
  mkdir -p "$repo/scripts" "$repo/share/sql" "$repo/share/ui" "$repo/share/demos/orders" "$repo/share/demos/fraud" "$repo/share/demos/iot"
  cp "$BATS_TEST_DIRNAME/../e2e-pick.sh" "$repo/scripts/"
  cat > "$repo/sinc" <<'EOF'
#!/usr/bin/env bash
SINC_VERSION="1.0.0"
# One pinned version set. Change these together, never one at a time.
FLUSS_VERSION="1.0.0"
UI_IMAGE="nginx:1.27-alpine"
KAFKA_SHA256="1111111111111111111111111111111111111111111111111111111111111111"
KAFKA_URL="https://example.invalid/kafka.jar"
MIN_MEMORY_GB=8
EOF
  for d in orders fraud iot; do
    for f in demo.sql.tmpl peek.sql demo.env notebook.json; do echo "-- $d" > "$repo/share/demos/$d/$f"; done
  done
  printf '%s\n' "<html>" "<p>Workbench</p>" "<p>Help</p>" "<p>More help</p>" "<p>Even more</p>" \
    '<script type="application/json" id="freshness-dial">' \
    "{\"sql\": \"ALTER TABLE \`{table}\` SET ('table.datalake.freshness' = '{value}')\"," \
    ' "options": [["10 seconds", "10s"], ["2 minutes", "120s"]]}' "</script>" \
    "<p>Footer</p>" "<p>Credits</p>" "<p>License</p>" "<p>Contact</p>" "</html>" >"$repo/share/ui/index.html"
  echo "SELECT 1;" > "$repo/share/sql/session.sql.tmpl"
  echo "# sinc" > "$repo/README.md"
  git -C "$repo" init -q
  commit "base"
  base="$(git -C "$repo" rev-parse HEAD)"
}

commit() { git -C "$repo" add -A && git -C "$repo" -c user.name=t -c user.email=t@example.invalid commit -q -m "$1"; }
change() { echo "-- changed" >> "$repo/$1"; }
pick() { commit "change"; run bash "$repo/scripts/e2e-pick.sh" "$base" HEAD; [ "$status" -eq 0 ]; }

@test "a change to the pinned versions runs every demo" {
  sed -i.bak 's/nginx:1.27-alpine/nginx:1.28-alpine/' "$repo/sinc" && rm "$repo/sinc.bak"
  pick
  [ "$output" = "all" ]
}

@test "a change to only a jar hash runs every demo" {
  sed -i.bak 's/^KAFKA_SHA256="1*"/KAFKA_SHA256="2222222222222222222222222222222222222222222222222222222222222222"/' "$repo/sinc" && rm "$repo/sinc.bak"
  grep -q '^KAFKA_SHA256="2' "$repo/sinc"
  pick
  [ "$output" = "all" ]
}

@test "the real sinc keeps its jar hashes inside the version block" {
  block="$(sed -n '/^# One pinned version set/,/^KAFKA_URL=/p' "$BATS_TEST_DIRNAME/../../sinc")"
  printf '%s\n' "$block" | grep -q '^PAIMON_S3_SHA256='
  printf '%s\n' "$block" | grep -q '^KAFKA_SHA256='
}

@test "a change to the rest of sinc runs orders" {
  sed -i.bak 's/MIN_MEMORY_GB=8/MIN_MEMORY_GB=9/' "$repo/sinc" && rm "$repo/sinc.bak"
  pick
  [ "$output" = "orders" ]
}

@test "a change to shared runtime files runs orders" {
  change share/sql/session.sql.tmpl
  pick
  [ "$output" = "orders" ]
}

@test "a change to the build script runs orders" {
  mkdir -p "$repo/scripts" && echo "# build" > "$repo/scripts/build.sh"
  pick
  [ "$output" = "orders" ]
}

@test "a change to the test's Kafka broker runs orders" {
  mkdir -p "$repo/tests" && echo "services: {}" > "$repo/tests/kafka.compose.yml"
  pick
  [ "$output" = "orders" ]
}

@test "a change to demos' SQL runs exactly those demos" {
  change share/demos/fraud/demo.sql.tmpl
  change share/demos/iot/peek.sql
  pick
  [ "$output" = "fraud iot" ]
}

@test "a change to a demo's notebook runs that demo" {
  change share/demos/iot/notebook.json
  pick
  [ "$output" = "iot" ]
}

@test "a change to a demo and to shared files runs both, once each" {
  change share/demos/fraud/demo.env
  change share/sql/session.sql.tmpl
  change share/demos/orders/demo.sql.tmpl
  pick
  [ "$output" = "fraud orders" ]
}

@test "a change to the web UI and docs runs nothing" {
  change share/ui/index.html
  change README.md
  pick
  [ "$output" = "" ]
}

@test "a change to the freshness dial's values runs orders" {
  sed -i.bak 's/"2 minutes", "120s"/"5 minutes", "300s"/' "$repo/share/ui/index.html" && rm "$repo/share/ui/index.html.bak"
  pick
  [ "$output" = "orders" ]
}

@test "a change to the dial's statement runs orders" {
  sed -i.bak "s/= '{value}')/= '{value}s')/" "$repo/share/ui/index.html" && rm "$repo/share/ui/index.html.bak"
  pick
  [ "$output" = "orders" ]
}

@test "a change elsewhere in the web UI runs nothing" {
  sed -i.bak "s/<p>Workbench</<p>The workbench</" "$repo/share/ui/index.html" && rm "$repo/share/ui/index.html.bak"
  pick
  [ "$output" = "" ]
}

@test "a deleted demo is not picked" {
  rm -rf "$repo/share/demos/iot"
  pick
  [ "$output" = "" ]
}
