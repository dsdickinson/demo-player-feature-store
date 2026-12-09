## Why

The current documentation assumes prior familiarity with data engineering and ML feature store tooling, jumping directly into execution commands and interview talking points without explaining what each technology actually does or why it is needed. Beginners reading the repository lack a clear, plain-language mental model of each tool's responsibilities and how raw gameplay events flow through the system from start to finish.

## What Changes

- Add a beginner-friendly conceptual introduction to the documentation explaining the core goal of an ML feature pipeline in plain language (turning raw events into reliable numbers for both model training and live predictions).
- Add a high-level technology guide covering every piece of the stack (**Apache Spark**, **Apache Iceberg**, **Apache Parquet**, **Feast**, **SQLite**, and **Apache Flink**), clearly defining what each tool is, its specific responsibilities in this project, and why it is used instead of doing everything in one tool.
- Add an end-to-end "follow along" data journey walkthrough that traces the synthetic gameplay events (`fixtures/events.jsonl`) step by step through batch aggregation, table versioning, historical point-in-time training lookups, online feature serving, and streaming parity verification.
- Clarify the runnable walkthrough steps (`./run_batch.sh` and `./run_stream.sh`) so beginners understand what happens behind the scenes when each command runs and how to interpret the console output.

## Capabilities

### New Capabilities
- `beginner-tech-documentation`: Beginner-accessible project documentation explaining the high-level role and responsibilities of each technology in the pipeline and providing an easy-to-follow end-to-end walkthrough of how everything works together.

### Modified Capabilities
<!-- No existing capabilities or specs are being modified. -->

## Impact

- **Documentation**: `README.md` (restructured and expanded for beginner clarity while preserving existing runnable instructions and interview drills).
- **Code & Scripts**: No functional or breaking changes to `spark_features.py`, `serve_features.py`, `feast_repo/`, `flink/`, `fixtures/events.jsonl`, `run_batch.sh`, or `run_stream.sh`.
