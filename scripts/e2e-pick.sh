#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Picks the demos the end-to-end test (tests/e2e.py) runs for a change.
#
#   scripts/e2e-pick.sh <base commit> <head commit>
#
# Prints one line: "all", a list of demo names, or nothing (no run needed).
#   - the pinned versions at the top of sinc changed: all
#   - sinc, its build, the Compose template, session SQL, nginx.conf, the
#     agent, or the e2e test itself (with its Kafka broker) changed: orders
#   - the web UI's freshness dial or a lake table setting it writes changed:
#     orders (the test runs the dial's statement, whatever the demos)
#   - a demo's SQL, settings or notebook changed: that demo
#   - anything else (the rest of the web UI, skills, docs): nothing
# Whatever the demos, every run also tests the Kafka connector and the
# freshness dial, so "orders" is enough for any change to those.
# Tested by scripts/test/e2e-pick.bats.
set -euo pipefail
cd "$(dirname "$0")/.."
base="${1:?usage: e2e-pick.sh <base> <head>}"
head="${2:?usage: e2e-pick.sh <base> <head>}"

# The version block: from the "One pinned version set" comment to the last jar URL.
versions() { git show "$1:sinc" 2>/dev/null | sed -n '/^# One pinned version set/,/^KAFKA_URL=/p'; }
if [ "$(versions "$base")" != "$(versions "$head")" ]; then echo all; exit 0; fi

demos=""
add() { case " $demos " in *" $1 "*) ;; *) demos="${demos:+$demos }$1" ;; esac; }
for file in $(git diff --name-only "$base" "$head"); do
  case "$file" in
    sinc|scripts/build.sh|share/compose.yml.tmpl|share/sql/*|share/nginx.conf|share/agent/*) add orders ;;
    tests/e2e.py|tests/kafka.compose.yml|tests/__init__.py|scripts/e2e-pick.sh|scripts/ci-docker-disk.sh|.github/workflows/e2e.yml) add orders ;;
    share/ui/index.html)
      # Changed lines, or their 3 lines of context, at the dial (its freshness-dial JSON
      # block) or a table.datalake.freshness setting. Not the @@ hunk headers: git puts
      # the nearest "function" line there.
      if git diff -U3 "$base" "$head" -- "$file" | grep -E '^[-+ ].*(table\.datalake\.freshness|freshness-dial|Freshness dial)' >/dev/null; then add orders; fi ;;
    share/demos/*/demo.sql.tmpl|share/demos/*/peek.sql|share/demos/*/demo.env|share/demos/*/notebook.json)
      name="${file#share/demos/}"; name="${name%%/*}"
      [ -d "share/demos/$name" ] && add "$name" ;;
  esac
done
echo "$demos"
