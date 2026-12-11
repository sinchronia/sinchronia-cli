<!-- SPDX-License-Identifier: Apache-2.0 -->
## What and why

<!-- What this changes and why. Link the issue if there is one. -->

## Checks

- [ ] `make lint test build` passes locally
- [ ] Changed web UI code that talks to Flink: ran `make e2e` on real Docker (CI runs it for changes to `sinc`, the Compose template or a demo's SQL)
- [ ] Changed the Fluss, Flink, Paimon or connector versions: all of them move together, and the e2e check ran every demo
- [ ] User-facing change: `CHANGELOG.md` updated

## Generative AI

- [ ] No generative AI tools used
- [ ] Generative AI tools used, named below, following [AGENTS.md](../blob/main/AGENTS.md) and [CONTRIBUTING.md](../blob/main/CONTRIBUTING.md#working-with-ai-coding-agents)

Generated-by: <!-- tool and version, for example Claude Code (Claude Opus 5.5) -->
