---
name: create-a-sinc-demo
description: Create or change a demo for sinc, the open Streamhouse sandbox (Apache Flink, Apache Fluss, Apache Paimon). Use this whenever someone wants a new sinc demo, pipeline or scenario, wants to adapt an existing one to their own data or story, or asks why a demo they wrote does not start, does not show up in the workbench or is not stopped with the others.
license: Apache-2.0
---

# Create a sinc demo

A sinc demo is a folder with four files. sinc turns it into tables and Flink jobs, a card on the Demos page, a notebook and a picture on the Pipeline page. Start from a working copy, then change it:

```shell
sinc demo new <name>      # name: lower-case letters and digits, 2 to 20 characters, no dashes
```

This writes `~/.sinc/my-demos/<name>/`. After every change run `sinc up` (it publishes the files to the workbench), then `sinc demo <name>`.

The folder also holds `AGENTS.md`, `CLAUDE.md`, `.agents/` and `.claude/`. sinc writes them for coding agents, with this skill inside, and replaces them on every `sinc up`. Leave them as they are: only the four files below are yours to change.

## The four files

| File | What it is |
| --- | --- |
| `demo.sql.tmpl` | Flink SQL that creates the tables and starts the jobs |
| `notebook.json` | The card, the notebook cells and what the Pipeline page needs to know |
| `demo.env` | Title, blurb and the names sinc uses on the command line |
| `peek.sql` | Two counts that `sinc peek` shows in the terminal |

## Rules that keep a demo working

These are the things that break demos. Each has a reason, so keep the reason in mind when a case is not covered here.

1. **Name every job `sinc-<name>-<something>`,** with `SET 'pipeline.name' = '…'` before each `INSERT`, and end the file with `RESET 'pipeline.name'`. sinc finds, stops and cleans up a demo by this prefix. A job without it is treated as the user's own pipeline and is never stopped with the demo.
2. **Call the first job `sinc-<name>-main`.** sinc decides whether the demo is running by looking for this job. It must be the same value as `DEMO_MARKER` in `demo.env` and `marker` in `notebook.json`.
3. **No dash in the demo name.** sinc reads the demo name from the job name up to the first dash after `sinc-`.
4. **Every statement must be safe to run twice:** `CREATE TABLE IF NOT EXISTS`, `CREATE TEMPORARY TABLE IF NOT EXISTS`. Starting a demo again runs the whole file again.
5. **Create generator tables before `USE CATALOG fluss_catalog`,** and read them as `` `default_catalog`.`default_database`.<table> ``. They are temporary tables of Flink, not Fluss tables, and each needs a name no other demo uses.
6. **Put backticks around column names, and never use a reserved word of Flink SQL bare** in notebook queries. `views` once broke a demo. `tests/flink-reserved.txt` in the sinc repository has the list.
7. **Give every table a primary key and switch the lake on** (`'table.datalake.enabled' = 'true'`), unless you know you want otherwise. Snapshot queries on a Fluss table without the lake only work as key lookups or with `LIMIT`.
8. **Keep `@@S3_KEY@@` and `@@S3_SECRET@@` as they are.** sinc fills them in.
9. **Do not change the columns of a table that already holds data.** On Fluss 1.0.0, reading a table after `ALTER TABLE … ADD` failed. Drop the tables (the card has "Delete its tables") and start again.
10. **Count the slots.** Every job needs at least one Flink slot, and the sandbox has 10 by default (`sinc up --slots N` changes that). Three or four jobs per demo is a good size.

## notebook.json

Keep these in step with the SQL:

- `id`, `demo`: the demo name. `prefix`: `sinc-<name>-`. `marker`: `sinc-<name>-main`.
- `tables`: every table the demo creates, in the order they should be deleted (those that others depend on last). `lake`: the ones that are tiered. `main`: the table that collects rows. `summary`: the last table created.
- `jobs`: one entry per job name with `verb` (one short word for the picture), `reads`, `lookups`, `writes` and `gen` (generator tables among the reads). The Pipeline page draws from this.
- `cells`: the notebook. Kinds of cell:
  - `{"type": "note", "title": …, "text": …}`, with `"stage"` set to `capture`, `transport`, `transform`, `govern` or `serve` to start a chapter. Use all five, in this order.
  - `{"type": "sql", "sql": …, "mode": "batch" | "streaming"}`. Batch is a snapshot, streaming is a live read.
  - `{"type": "expect", "table": …, "rules": […]}` with rules such as `amount is not null`, `id is unique`, `amount between 0 and 500`, `kind in a, b, c`, `rows keep arriving`, `lake is fresh within 90 seconds`.
- `experiments` (optional): `xray.tables` lists tables that collect rows, for the x-ray on the Experiments page.

Write the notebook for someone who has never seen streaming: one idea per note, plain words, and say what to look for in the result.

## Check your work

1. `sinc up`, then `sinc demos`: the demo is listed with the number of slots it needs.
2. `sinc demo <name>`: it starts. If not, the reason is in `~/.sinc/logs/demo.log`.
3. `sinc doctor`: no job is restarting. If one is, doctor prints why.
4. In the workbench: the card shows "Running", every notebook cell runs, the Pipeline page shows every table and job, and Stop on the card stops every job of the demo.

To offer a demo to everyone, copy its four files into `share/demos/<name>/` of the sinc repository and run `make test`, which checks most of the rules above.
