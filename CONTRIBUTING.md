<!-- SPDX-License-Identifier: Apache-2.0 -->
# Contributing

Thank you for helping. sinc is small on purpose: one bash script plus the files in `share/`.

## Ground rules

- **One pinned version set.** Fluss, Flink, Paimon and the connector versions change together, in one pull request, after a full run on real Docker. Each new version needs its new image digest or jar SHA-256: the comments at the top of `sinc` say how to get them.
- **Everything stays open source.** sinc only starts software under an open source license, from its official source.
- **Plain words.** Messages say what happened and which command fixes it.
- **No new dependencies on the host.** sinc needs Docker, bash, curl and tar. Nothing else.

## Before you open a pull request

```shell
make lint test build
```

- `make lint` needs `shellcheck`.
- `make test` runs without Docker. It needs:
  - Python 3 with the packages in `tests/requirements.txt`: `python3 -m pip install -r tests/requirements.txt`
  - [bats](https://github.com/bats-core/bats-core): `brew install bats-core`, or `apt-get install bats`
- `make e2e` runs sinc on real Docker (8 GB of memory, on Linux or macOS) with the orders demo, or every demo with `make e2e DEMOS=all`.
  - CI runs it for you when a pull request changes `sinc`, the Compose template, the session SQL, `nginx.conf`, the agent or a demo's SQL.
  - If you change web UI code that talks to Flink, run it yourself and say so in the pull request.

CI runs the same lint, test and build on every pull request, on Linux and macOS, plus the end-to-end test on Linux when the change needs it. Pull request titles follow [Conventional Commits](https://www.conventionalcommits.org/) (`feat: …`, `fix(ui): …`), so a squash merge leaves a readable history on `main`.

## Working with AI coding agents

[`AGENTS.md`](AGENTS.md) describes this repository for coding agents: its layout, the commands and the rules above. `CLAUDE.md` points to it, and the skills in `share/skills/` are linked where Claude Code and Codex look for them. Keep `AGENTS.md` up to date when you change how the repository works.

You answer for an AI-assisted change as if you wrote it yourself: read the whole diff, run `make lint test build`, and in the pull request say what you checked on real Docker. Say so in the pull request, too: the template asks which tools you used, following the [ASF guidance on generative tooling](https://www.apache.org/legal/generative-tooling.html).

## Adding a demo

Create `share/demos/<name>/` with `demo.sql.tmpl`, `peek.sql`, `notebook.json` and `demo.env`. Copy an existing one. The rules that keep a demo working are in [the skill for making demos](share/skills/create-a-sinc-demo/SKILL.md): read them yourself, or let a coding agent use the skill. Put the part most likely to fail last in `demo.sql.tmpl`, so the rest of the demo still loads.

You write no new test for a demo: the tests find it by its folder.

- The first batch cell of the notebook counts the rows of the main table in the lake: `SELECT COUNT(*) … FROM <main>$lake`. It's the first thing the demo shows, and the end-to-end test runs it until rows arrive. `make test` checks it.
- `make test` also checks the notebook and SQL against most of the rules in the skill, and that the shell completion in `sinc` names the demo. Add the name to both demo lists in `cmd_completion`.
- CI runs the end-to-end test for a pull request that changes a demo. To run it yourself: `make e2e DEMOS=<name>`.

## License

By contributing you agree that your contribution is licensed under the Apache License 2.0.
