<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- Written by sinc. "sinc up" replaces this file, so keep your own notes elsewhere. -->
# The sinc demo `__NAME__`

This folder is a demo for sinc, the open Streamhouse on this machine (Apache Flink, Apache Fluss and Apache Paimon). It was made with `sinc demo new __NAME__`.

Before you change anything here, read the skill `create-a-sinc-demo`: `.agents/skills/create-a-sinc-demo/SKILL.md`, or `.claude/skills/create-a-sinc-demo/SKILL.md` for Claude Code. It holds the rules that keep a demo working.

## What to change

| File | What it is |
| --- | --- |
| `demo.sql.tmpl` | Flink SQL that creates the tables and starts the jobs |
| `notebook.json` | The card, the notebook cells and what the Pipeline page needs to know |
| `demo.env` | Title, blurb and the names sinc uses on the command line |
| `peek.sql` | Two counts that `sinc peek` shows in the terminal |

Only these four files belong to the demo. `AGENTS.md`, `CLAUDE.md`, `.agents/` and `.claude/` are written by sinc and replaced on every `sinc up`.

## Check a change

```shell
sinc up               # publish the change to the workbench
sinc demo __NAME__    # start the demo
sinc doctor           # no job is restarting; if one is, doctor says why
```

If the demo does not start, the reason is in `~/.sinc/logs/demo.log`.
