<!-- SPDX-License-Identifier: Apache-2.0 -->
# sinc

The open Streamhouse on your laptop. A Sinchronia project. Sinchronia is a Ververica brand.

`sinc` starts Apache Flink, Apache Fluss and an Apache Paimon lake on your machine, switches lake tiering on, and serves a workbench in your browser: demos you start and stop, notebooks, a SQL editor, a live pipeline view and an endpoint for AI agents.

A Streamhouse, as defined at [streamhouse.com](https://streamhouse.com/definition/), captures, transports, transforms, governs and serves the current state of a business. The workbench is organised around those five jobs. Everything it runs is open source.

## Install

```shell
curl -fsSL https://github.com/sinchronia/sinchronia-cli/releases/latest/download/install.sh | sh
```

The installer downloads one file, verifies its checksum, puts `sinc` on your PATH and starts the Streamhouse with the demo. You need Docker with about 8 GB of memory, on macOS or Linux (Windows: WSL).

Other ways:

```shell
SINC_NO_START=1 sh install.sh   # install only
sh install.sh --version 1.0.0   # a specific release
./sinc up --demo                # straight from a source checkout
```

### Check a download

The checksum the installer verifies catches a damaged download. To check that a file was built from this repository by its release workflow, download it and verify its build provenance with the [GitHub CLI](https://cli.github.com):

```shell
curl -fsSLO https://github.com/sinchronia/sinchronia-cli/releases/latest/download/sinc
gh attestation verify sinc --repo sinchronia/sinchronia-cli
```

`install.sh` is attested too.

Then open http://localhost:8090, or type `sinc ui`.

## What you get

| Part | Version | Role |
| --- | --- | --- |
| Apache Fluss | 1.0.0 | Streaming storage |
| Apache Flink | 1.20 | Compute, the tiering service and the SQL gateway |
| Apache Paimon | 2.0.0 | Lake format |
| RustFS | 1.0.0-alpha.83 | Local S3-compatible object storage |
| Apache ZooKeeper | 3.9.2 | Coordination for Fluss |
| nginx | 1.27 | Serves the web UI |
| Python | 3.12 | Runs the agent endpoint (standard library only) |

The versions are pinned as one set. The Docker setup follows the [Apache Fluss quickstart](https://fluss.apache.org/docs/quickstart/lakehouse/).

## The workbench

Open http://localhost:8090, or type `sinc ui`.

- **Streamhouse:** the home page. A live panel (what is streaming, rows per second, how far the lake is behind, Flink slots), then the five jobs of a Streamhouse (capture, transport, transform, govern, serve) with who does each one in your sandbox and the line of SQL or the command that goes with it.
- **Demos:** ten demos as cards, the four model demos under "Machine learning". Start and stop each one from here. One runs at a time, to go easy on your laptop; stopping a demo frees its Flink jobs and keeps its tables. A table lists every running Flink job with a Stop button.
- **Notebooks:** every demo comes as a notebook in five chapters, one per job, with text and SQL cells that run real queries and show the result under each cell. "Make a copy I can edit" turns it into your own: click any text to change it, add, move and delete cells, export it as a file, import a colleague's.
- **SQL:** a free editor with the catalog (click a table to see its columns, key and where it comes from), "Snapshot" (read once) and "Live" (keep reading), saved queries, bar charts and CSV download.
- **On every query, in notebooks and on the SQL page:** "Explain" shows Flink's plan for the statement without running it, with a list of its steps in plain words. After a snapshot, "Keep re-running" runs the query again every 5 seconds and highlights the cells that changed.
- **Pipeline:** the whole Streamhouse in one picture, in three lanes. On top, the flow through Flink jobs and Fluss tables, drawn from what is running. Under every tiered table, its Apache Paimon table with the latest commit. At the bottom, the object storage bucket with the files each table is made of. Click anything to see more or to query it. Click a table to query it. "New pipeline" turns a query into a new table that Flink keeps filled.
- **Experiments:** three ways to see what a Streamhouse is: follow one row you made, x-ray a table, and race a scheduled job against a table that stays current. See below.
- **Your data:** load a CSV file from the browser (up to 2,000 rows), or try a sample file.
- **Agents:** how to connect an AI agent, what it can do, and buttons that send the same requests an agent would send.
- **Activity:** everything sinc did, from the browser and the terminal, with the SQL behind each step.
- **Health:** what `sinc doctor` checks, in the browser.

The workbench talks to Flink's own SQL gateway, which sinc starts as one more container. It is reachable only from your own machine.

## Experiments

The Experiments page turns the idea of a Streamhouse into three things you can watch. They need a running demo; the Orders demo has all three.

1. **Follow one row.** Fill in a small form (an order, or a card payment in the fraud model demo) and press the button. A stopwatch shows when your row reaches each place: the Fluss table, the table Flink builds from it, and the lake. In the fraud model demo your payment also gets its score, if the model is deployed.
2. **X-ray of a table.** One bar with two parts: the rows already in the lake and the rows that are only in the live part. Below it, a chart of the live-only rows over time: it climbs while rows arrive and drops at every lake commit. A freshness dial asks the table for a commit every 10 seconds, 30 seconds or 2 minutes (`ALTER TABLE … SET ('table.datalake.freshness' = …)`), so you can watch the rhythm change. The dial is experimental.

   The tiering job asks Fluss for 1 due table every second and keeps visiting every lake table, also the tables of demos you stopped. With every demo tried, a new table still reaches the lake about 30 seconds after you create it: its freshness, plus a second or two. The limit: a table with new rows is followed at once by the next one, but a table without new rows, such as one from a stopped demo, takes a whole poll. So the job keeps up with about 30 lake tables at 30-second freshness. With more lake tables, or several tables at the dial's 10 seconds, a new table waits longer again.
3. **The race.** One question answered two ways, side by side. On the left a scheduled job that recomputes the answer from the lake files every 30 seconds, minute or 3 minutes (a scaled-down night). On the right a table that Flink keeps current. The page shows how old each answer is and how much the scheduled one is missing.

Every look the page takes is a short Flink job, so the experiments take turns (your row first, then the race, then the x-ray) and pause while Flink is full. The race only runs after you start it.

## Expectations: rules a table must keep

An expectations cell in a notebook holds rules for one table, one per line, in plain words:

```
table: datalake_enriched_orders
order_key is unique
total_price is not null
total_price between 0 and 1000000
order_priority in low, medium, high
rows keep arriving
lake is fresh within 90 seconds
```

The rules are checked again and again (every 20 seconds) while the notebook is open. A kept rule shows how many rows keep it, a broken rule turns red, says how many rows break it and offers "Show the rows". When a rule breaks or recovers, it is noted under Activity. All counting rules of a cell are answered by one query, so a cell costs one short Flink job per round, and rounds are skipped while Flink is full.

The Orders notebook and the four model notebooks each have one. In your own notebooks, add one with "+ Expectations" and edit the lines.

## From features to a model

Four demos are made for data scientists and data engineers. Each goes the whole way in one notebook, and they sit under "Machine learning" on the Demos page.

| Demo | Command | What the model does | Kind |
| --- | --- | --- | --- |
| Model: card fraud | `sinc demo ml` | Flags card payments that look like fraud | Yes or no |
| Model: machine failures | `sinc demo mlmachines` | Warns when a sensor reading looks like the ones before a failure | Yes or no |
| Model: who will buy | `sinc demo mlshop` | Spots shop visitors who are likely to buy | Yes or no |
| Model: delivery time | `sinc demo mlparcels` | Estimates how many hours a delivery will take | A number |

Every one of them follows the same path:

1. **Capture and transport:** events arrive, 20 a second, and are kept as a table.
2. **Features:** one Flink job keeps a row of features per card, machine, visitor or route current. A second one writes, for every event, those features as they were at that moment, plus a label. That table is the training set, and no row in it has seen the future.
3. **Train on the lake:** a cell reads the history from the lake part of that table and fits a small model in your browser (logistic regression for yes or no, linear regression for a number). It holds a fifth of the rows back and tells you, in plain numbers, how good the model is and which features matter.
4. **Deploy:** the model is small enough to be one SQL expression. A cell shows that SQL and starts it as a Flink job, which gives every new event its score or estimate in a new table. Train again, deploy again, and the job is replaced.
5. **Serve and judge:** watch the results arrive live, check them against what really happened, look at the top of the list, or let an agent ask.

The labels are invented by a rule and some chance, and the models are deliberately simple. The point is the path, not the accuracy: features that are always current, history that stays put for training, and a model that runs where the data flows.

## Agents

sinc runs an agent endpoint at `http://localhost:8091/mcp`. It speaks the Model Context Protocol (MCP) over HTTP, so an AI agent can read the current state of your Streamhouse: list tables, describe them, look one row up by its key and run SELECT queries. It can also report what is on object storage. It is read-only and listens only on your own machine.

```shell
sinc agent                                                        # shows the address and how to connect
claude mcp add --transport http sinc http://localhost:8091/mcp    # Claude Code
```

Any other MCP client works the same way: add a server of type `http` with that address. What agents ask shows up in the workbench under Activity.

## Commands

| Command | What it does |
| --- | --- |
| `sinc up [--demo[=name]]` | Start the Streamhouse. Safe to run again. Shows Docker's own progress while it downloads images and starts containers; `--quiet` (or `SINC_QUIET=1`) shows one line with a timer instead. |
| `sinc up --slots N` | Give Flink N task slots (default 10, at most 200). The number is remembered. More slots let more jobs start; they do not add memory. |
| `sinc demo [name]` | Start a demo: `orders`, `clickstream`, `iot`, `fraud`, `logistics`, `cdc`, or one of the model demos `ml`, `mlmachines`, `mlshop` and `mlparcels`. Stops the one that is running (`--keep` runs both). |
| `sinc demo stop [name]` | Stop a demo, or all of them. Its tables are kept. |
| `sinc demos` | List the demos: which one runs, how it is doing (running, starting, restarting, partly), the slots each needs and how many are free. |
| `sinc demo new <name>` | Make your own demo from a working copy. See "Your own demo". |
| `sinc stop`, `sinc start` | Pause the Streamhouse and continue later. Tables are kept, demo pipelines are restarted. |
| `sinc peek` | Read the demo table from the lake, then from lake plus live stream. |
| `sinc sql` | Flink SQL shell inside the Fluss catalog. |
| `sinc agent` | How to connect an AI agent to your Streamhouse. |
| `sinc break flink` | Kill the Flink worker and watch the pipelines recover. |
| `sinc load <file.csv>` | Turn a CSV file into a table. `--table name`, `--key column`. |
| `sinc connect kafka` | Experimental. Read a Kafka topic into a table. `--brokers host:9092 --topic name`. See "Your own Kafka topic". |
| `sinc share`, `sinc import` | Bundle your pipelines and data, and run someone else's bundle. `import` shows the SQL first and asks; `--yes` skips the question, `--force` lets the bundle replace files of yours. |
| `sinc doctor` | Check memory, containers, storage, Flink, the UI, tiering, jobs and capacity. For a job that is restarting, it prints the reason Flink recorded. |
| `sinc cleanup` | Stop the jobs that do not belong: other demos, doubles, forgotten queries. `--dry-run` shows the plan, `--keep <demo>` picks the demo that stays, `--yes` skips the question. |
| `sinc ui`, `sinc open`, `sinc urls` | Open the web UI, the Flink dashboard, or list the addresses. |
| `sinc logs [service]` | Follow container logs. |
| `sinc down` | Stop everything and delete the Streamhouse's data. |
| `sinc update`, `sinc uninstall` | Install the latest release, or remove everything. |
| `sinc completion` | Shell completion for bash and zsh. |

`load`, `connect`, `share`, `import`, `stop` and `start` are marked experimental.

The `cdc` demo imitates the change stream of a shop database. There is no real database in the sandbox.

## Your own Kafka topic (experimental)

Bring a stream you already have. `sinc connect kafka` reads one topic into a table that is both live and in the lake, with no code:

```shell
sinc connect kafka --brokers host.docker.internal:9092 --topic web.events
```

Each message becomes one row: the message as text in `message`, plus `kafka_time`, `kafka_partition` and `kafka_offset`. The table is named after the topic (`web_events`), or after `--table`. It is a lake table like the demos' tables, so notebooks, the X-ray and the agent endpoint work on it. For JSON messages: `SELECT JSON_VALUE(message, '$.field') FROM web_events`. The SQL is in `~/.sinc/pipelines/kafka_<table>.sql`.

It is experimental. Know this before you point it at a Kafka that matters:

- **Bring your own Kafka.** sinc does not start one.
- **Plain connections only.** There are no settings for passwords (SASL) or TLS, so most company clusters are out of reach.
- **Kafka on this machine:** use `host.docker.internal:9092`, from inside sinc's containers. Kafka then hands Flink the address in its `advertised.listeners` setting, and that address must work from inside the containers too. A broker that advertises `localhost:9092` does not: give it a listener that advertises `host.docker.internal:9092`.
- **It reads the whole topic** the first time, from the oldest message, then goes on from where it stopped.
- **It writes to your Kafka.** It keeps its read position on your cluster, as the consumer group `sinc-<table>`.
- **The message only.** Keys and headers are not kept.
- **The check mark means Flink accepted the job**, not that messages arrived. If the table stays empty, run `sinc doctor`: it lists jobs that fail and the reason Flink recorded.
- **It stays connected.** `sinc start` reconnects it. To remove it, delete `~/.sinc/pipelines/kafka_<table>.sql` and cancel the job that writes into the table in the Flink dashboard (`sinc open`).

## Your own demo

```shell
sinc demo new webshop      # a name of lower-case letters and digits
sinc demo webshop          # it works as it is
```

`sinc demo new` writes four files to `~/.sinc/my-demos/webshop/`: the SQL that creates the tables and starts the jobs, the notebook, a small file with the title, and two counts for `sinc peek`. The copy runs as it is (ten invented rows a second, one table, one summary, a notebook with all five chapters and an expectations cell), so you change a working demo instead of starting from nothing. After each change, `sinc up` publishes it to the workbench.

The rules that keep a demo working (how jobs must be named, what must be safe to run twice, which words to avoid) are written down in [`share/skills/create-a-sinc-demo/SKILL.md`](share/skills/create-a-sinc-demo/SKILL.md). It is written as a skill for AI coding agents, and it reads just as well for a person. `sinc demo new` puts a copy in the demo's folder, where Claude Code, Codex and other agents find it: open your agent in `~/.sinc/my-demos/webshop/` and it writes the demo with you. `sinc up` keeps the copy current after an update.

## What is real, what is generated, what is verified

- **Real:** Apache Flink, Apache Fluss, Apache Paimon on S3-compatible object storage, Flink's SQL gateway. Every number in the workbench comes from them.
- **Generated:** all demo data. Labels in the model demos are invented by a rule plus chance. Nothing connects to a real system unless you load a file or connect a Kafka topic yourself.
- **Verified on a real machine:**
  - macOS, with Docker Desktop and with Colima: starting the stack, the workbench talking to Flink SQL, starting demos and running notebook cells.
  - Linux (Ubuntu, on GitHub's runners): every demo reaching the lake, `sinc doctor`, setting the freshness dial, and one case of the Kafka connector: `sinc connect kafka` against an Apache Kafka broker on sinc's own Docker network, without passwords or TLS. The end-to-end test, `tests/e2e.py`, checks all of this on real Docker, for pull requests that change the stack, every week, and before every release.
- **Verified against stand-ins only** (programs that answer like Docker, Flink and the SQL gateway): the rest of the command line, its error messages and the MCP agent endpoint, in `tests/test_cli.py` and `tests/test_agent.py`. On macOS these tests run `sinc` with `/bin/bash`, the bash 3.2 a stock Mac has.
- **Verified without the network:** the installer, on Linux and macOS. `tests/test_install.py` builds the release files, installs from them with `sh`, and checks that a wrong checksum installs nothing. Real Flink and Fluss have disagreed with a stand-in before: a reserved word broke a query, and reading a table after adding a column failed on Fluss 1.0.0. If something does not work for you, the error box has "Copy the full message"; please open an issue with it.
- **Not verified:** Windows (WSL), the one-line install downloading from GitHub, the workbench in a browser on Linux, and the Kafka connector with a broker outside Docker (`host.docker.internal`) or on macOS.

## Capacity

Flink in this sandbox has 10 slots, and every job needs at least one: each demo pipeline, each pipeline of yours, and every query while it runs. When the slots are gone, new jobs wait and nothing tells you why, so sinc does:

- The workbench shows a banner when Flink is full or over its limit, refuses to start a query that would only wait, and asks before starting a demo that does not fit.
- **Clean up** (the button in the banner and on the Demos page, or `sinc cleanup`) shows which jobs would be stopped and why, then stops them. It keeps the tiering job, one demo and the pipelines you made. It stops jobs of other demos, doubles and queries that were left running. Tables and rows are never touched.

## Good to know

- Files and logs live in `~/.sinc`. Set `SINC_HOME` to move them.
- Busy port? sinc moves to the next free one and remembers it (`sinc urls`).
- `sinc down` deletes the data inside the Streamhouse but keeps `~/.sinc/pipelines` and `~/.sinc/data`.
- Every port sinc opens listens only on your own machine (127.0.0.1). The workbench, the Flink dashboard and the agent endpoint also answer only to `localhost` or `127.0.0.1` with their port, so a website you visit can't reach them under another name. The object storage needs its password. Do not expose the ports.
- Flink is reached through the workbench's proxy, also at the Flink dashboard's address. The proxy lets you read and cancel jobs, but not upload or start one: start jobs with SQL.
- Your install has its own random password for the object storage, kept in `~/.sinc/s3-secret`. `sinc urls` shows it. Pipeline files in `~/.sinc/pipelines` hold the placeholder `@@S3_SECRET@@` instead, so you can share them.
- To change the password: `sinc down && rm "${SINC_HOME:-$HOME/.sinc}/s3-secret" && sinc up`. This deletes the data inside the Streamhouse.
- `sinc load` guesses column types from the first rows and does not handle commas inside quoted fields.
- A "Live" query is a running Flink job. Press Stop when you are done.
- Notebooks, saved queries and pipelines you create in the workbench are kept in your browser, not on disk. Export notebooks to keep or share them.
- After `sinc start`, pipelines you created in the web UI are not restarted. Their tables and rows are still there.

## Not in the open version

sinc is for one person on one machine. Do not use it for production data. Running a Streamhouse in production (Kubernetes, high availability, security, governance, support) is what [Ververica](https://www.ververica.com) offers.

## Develop

```shell
make lint     # shellcheck
make test     # command line tests, no Docker needed
make build    # dist/sinc (self-contained), dist/install.sh, checksums
```

The script is `sinc`. Everything it writes to disk comes from `share/`: the Docker Compose template, the web UI, and one folder per demo. A release bundles `share/` into the single `sinc` file. See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE). The names Sinchronia and Ververica are trademarks and are not covered by the license.

### No warranty, no liability

sinc is provided "as is", without warranty of any kind (section 7 of the Apache License 2.0). Unless the law requires it, for example for deliberate or grossly negligent acts, the people who made sinc are not liable for damages that come from using sinc or from not being able to use it, such as work stoppage or a computer that stops working (section 8). See [LICENSE](LICENSE) or the [text on apache.org](https://www.apache.org/licenses/LICENSE-2.0) for the exact terms.

sinc downloads and starts other software, such as Apache Flink, Apache Fluss and Apache Paimon. Each comes from its own project, under its own license. [NOTICE](NOTICE) lists them.
