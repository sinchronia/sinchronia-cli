<!-- SPDX-License-Identifier: Apache-2.0 -->
# AGENTS.md

Guidance for AI coding agents working in this repository. `CLAUDE.md` is a symlink to this file.

## What this is

`sinc` is the open Streamhouse on your laptop: a single bash script that starts Apache Flink, Apache Fluss, and an Apache Paimon lake with Docker Compose, switches lake tiering on, loads demos, and serves a browser workbench plus a read-only MCP endpoint for AI agents. It is a Sinchronia by Ververica project, licensed under Apache 2.0.

sinc is small on purpose: one bash script plus the files in `share/`.

## Layout

| Path | What it holds |
| --- | --- |
| `sinc` | The whole command line, in bash. Holds `SINC_VERSION` and the pinned version set. |
| `share/compose.yml.tmpl` | The Docker Compose template. |
| `share/ui/index.html` | The whole workbench (single-page web UI), served by nginx. |
| `share/agent/server.py` | The MCP agent endpoint. Python 3.12, standard library only. |
| `share/demos/<name>/` | One folder per demo: `demo.sql.tmpl`, `peek.sql`, `notebook.json`, `demo.env`. |
| `share/demo-template/` | What `sinc demo new` copies. Its `AGENTS.md` goes into users' demo folders for their coding agents. |
| `share/skills/` | Skills for coding agents. Shipped in every release and copied into users' demo folders, so a change here is user-facing. `create-a-sinc-demo` holds the rules for writing a demo. |
| `.agents/skills`, `.claude/skills` | Symlinks to `share/skills`, so Codex and Claude Code find the skills in a checkout. Edit the files in `share/skills/`. |
| `share/sql/`, `share/samples/`, `share/nginx.conf` | Session SQL, sample CSV files, and the UI's nginx config. |
| `tests/test_cli.py` | Command line tests, a `unittest` module: runs the real `sinc` against the stand-ins for `docker` and `curl` in `tests/fakes/`, one temporary `SINC_HOME` per test class. |
| `tests/test_agent.py` | Tests for the MCP agent endpoint against a stand-in for Flink's SQL gateway, a `unittest` module. |
| `tests/test_install.py` | Tests for `install.sh`, a `unittest` module: builds the release files into a temporary folder and installs from them with `sh`, behind a stand-in `docker` that fails if called. It runs in `make test`, so CI runs it on Ubuntu and macOS for every pull request. |
| `tests/test_licences.py` | The licence rule, a `unittest` module: every file in the checkout carries its SPDX line or is on the short out-list, and the files sinc writes for the user (a new demo, the pipelines of `sinc load` and `sinc connect kafka`) start with it. |
| `tests/e2e.py` | The end-to-end test on real Docker, a `unittest` module: starts sinc and the demos, runs a notebook cell per demo until rows reach the lake. Run it with `make e2e`, never by plain test discovery. Each of its tests removes the lake tables it made, because every lake table slows down tiering for the next one. So the tests don't depend on their order. Its docstring explains. |
| `scripts/release-notes.sh` | Prints one version's section of `CHANGELOG.md`, the notes `release.yml` publishes. Tested by `scripts/test/release-notes.bats`. |
| `scripts/e2e-pick.sh` | Picks the demos the end-to-end test runs for a pull request. Tested by `scripts/test/e2e-pick.bats`. `scripts/ci-docker-disk.sh` gives Docker its own disk on CI runners. |
| `scripts/build.sh` | Builds `dist/`: the self-contained `sinc` (script + base64 tarball of `share/` after a `__SINC_PAYLOAD__` line), the installer, and checksums. |
| `install.sh` | The one-line installer. |

In a source checkout, `sinc` reads `share/` next to itself. A release bundles `share/` into the single file.

## Commands

```shell
make lint     # shellcheck on sinc, install.sh, scripts/, tests/fakes/ (needs shellcheck)
make test     # tests/test_*.py and scripts/test, no Docker needed (needs python3 with tests/requirements.txt, and bats)
make build    # dist/
make e2e      # dist/sinc on real Docker, the orders demo (DEMOS=all, or names)
./sinc up --demo   # the real stack, on real Docker
```

Run `make lint test build` before you open a pull request. CI runs the same on Linux and macOS.

## Rules

- **One pinned version set.** The versions at the top of `sinc` depend on each other: the Flink image is built for one Fluss version, the Paimon jar must match what Fluss tiers into, and the Kafka connector is built for one Flink line. Change them together, in one pull request, after a full run on real Docker. The tests run against stand-ins and can't catch a mismatch. A new version also needs its new image digest or jar SHA-256, made with the steps in the comments at the top of `sinc`. Take a jar's hash only after its signature checks out.
- **Everything stays open source.** sinc only starts software under an open source license, from its official source.
- **No new host dependencies.** sinc needs Docker, bash, curl, and tar. Nothing else. The agent endpoint uses the Python standard library only.
- **Portable bash.** The script must work on macOS and Linux. Avoid GNU-only flags in `sed`, `date`, `grep`, and so on, and newer bash features such as `declare -A` and `mapfile`.
- **Plain words.** User-facing messages say what happened and which command fixes it. Docs and UI text use short sentences and everyday words. A demo is called a demo everywhere (not a scenario).
- **Tests use stand-ins.** `tests/test_cli.py` and `tests/test_agent.py` fake Docker, Flink, and the SQL gateway. Run them with `python3 -m unittest discover -s tests -t .` (`make test` does). Passing tests do not prove the change works on real Flink or Fluss. `tests/e2e.py` runs on real Docker: in CI for pull requests that change `sinc`, the Compose template, the session SQL, `nginx.conf`, the agent or a demo's SQL, every week and before every release. For other changes that can break the real stack, such as web UI code that talks to Flink, run `make e2e` and say so in the pull request.
- **Flink reserved words.** Demo SQL must not use a Flink reserved word as a bare name. The list is in `tests/flink-reserved.txt`, and a test checks it.
- **Licence line.** Every file that can hold a comment starts with `SPDX-License-Identifier: Apache-2.0` in its own comment syntax (`#`, `--`, `<!-- -->`), after a shebang or `<!doctype html>` if it has one. That includes docs and the demo template, so a demo made with `sinc demo new` starts with the line too. A `SKILL.md` has `license: Apache-2.0` in its frontmatter instead, because the frontmatter must come first. Left out: `LICENSE`, `NOTICE` and `VERSION` at the root, JSON and CSV (no comments), SVG images (the logos are trademarks), and the bundled fonts in `share/ui/fonts/` with their licence (SIL Open Font License 1.1). The pipelines `sinc load` and `sinc connect kafka` write start with the line too, once: sinc drops the one in the session SQL it pastes into them. `tests/test_licences.py` holds the same rule and fails on a file without its line.
- **Changelog.** For a user-facing change, add a line under `## Unreleased` in `CHANGELOG.md`.

## Adding a demo

Copy an existing folder in `share/demos/` and use the `create-a-sinc-demo` skill. Put the part most likely to fail last in `demo.sql.tmpl`, so the rest of the demo still loads. Demos are found by folder, but the shell completion in `sinc` lists them by name, so add the new name there too. `tests/test_cli.py` checks that the completion lists every demo folder. Then run `make test`.

You write no new test for a demo: the tests find it by its folder. The first batch cell of its notebook must count the rows of the main table in the lake (`SELECT COUNT(*) … FROM <main>$lake`): the end-to-end test runs it until rows arrive, and `tests/test_cli.py` checks it. Run the end-to-end test with `make e2e DEMOS=<name>`.

## Releases

`VERSION` and `SINC_VERSION` in `sinc` must match. `scripts/build.sh` fails otherwise. Before you tag, rename `## Unreleased` in `CHANGELOG.md` to `## <VERSION>`. Pushing a tag `v<VERSION>` runs `.github/workflows/release.yml`. It fails at once if the tag and `VERSION` differ or the changelog has no section for the version. Then it runs every demo on real Docker with a fresh `dist/`, attests those exact files (GitHub build provenance), and publishes them as a GitHub release with that section as notes. The release job never builds again, so what users download is what ran the demos. A version with a hyphen, such as `1.1.0-rc.1`, is published as a pre-release, which GitHub never serves as the latest, so the install line and `sinc update` skip it.

GitHub Actions are pinned by commit SHA, with the version in a comment. Dependabot updates both. Pin a new action the same way.

## Pull requests

- Branch from `main`. Pull requests are squash-merged.
- Titles follow Conventional Commits (`feat: …`, `fix(ui): …`, `docs: …`). CI checks this.
- Fill in the checklist in `.github/pull_request_template.md`.
- Fill in its "Generative AI" section: tick "Generative AI tools used" and set `Generated-by:` to your own tool and model, for example `Generated-by: Claude Code (Claude Opus 5.5)`.
