<!-- SPDX-License-Identifier: Apache-2.0 -->
# Changelog

## 1.0.0

The first public release of sinc, the open Streamhouse on your laptop.

- **One line starts a Streamhouse.** The installer puts `sinc` on your PATH and starts Apache Fluss 1.0.0, Apache Flink 1.20 and an Apache Paimon 2.0.0 lake on local object storage (RustFS), with lake tiering on. It runs on macOS and Linux and needs Docker with about 8 GB of memory.
- **One pinned version set.** Every image is pinned by digest and every jar by its SHA-256, checked on every `sinc up` and `sinc start`.
- **Ten demos:** orders, clickstream, sensors, fraud detection, logistics tracking and shop database changes, and four machine learning demos that train a model on the lake and score every new event. One runs at a time; stopping a demo keeps its tables.
- **A workbench in your browser** at http://localhost:8090: the five jobs of a Streamhouse with live numbers, demos you start and stop, notebooks you can copy and export, a SQL editor with Explain and Keep re-running, the pipeline as one picture, experiments, CSV upload, the activity log and a health page.
- **An endpoint for AI agents.** sinc speaks the Model Context Protocol at http://localhost:8091/mcp, so Claude Code or any other agent can list tables, look rows up and run SELECT queries. It is read-only.
- **Your own data and demos.** `sinc load` turns a CSV file into a table, `sinc connect kafka` reads a Kafka topic (experimental), `sinc share` and `sinc import` pass pipelines to a colleague, and `sinc demo new` starts your own demo, with the rules for coding agents in its folder.
