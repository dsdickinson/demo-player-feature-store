## ADDED Requirements

### Requirement: Plain-language conceptual overview
The documentation SHALL introduce what the demo builds and explain the core purpose of a machine learning feature pipeline in plain, jargon-free language suitable for a beginner before presenting terminal commands.

#### Scenario: Beginner reads the project introduction
- **WHEN** a reader with no prior feature-store or data-lakehouse experience opens `README.md`
- **THEN** the opening section explains what raw gameplay events are, what "features" mean (5-minute event count and total score per player), and why ML systems need both historical training snapshots and fast live lookups

### Requirement: High-level technology breakdown and responsibilities
The documentation SHALL explain at a high level what each piece of technology in the stack is and its specific responsibilities within this repository, covering Apache Spark, Apache Iceberg, Apache Parquet, Feast, SQLite, and Apache Flink.

#### Scenario: Reader looks up what each technology does
- **WHEN** a reader reviews the technology overview section of the documentation
- **THEN** each technology (Spark, Iceberg, Parquet, Feast, SQLite, Flink) has a dedicated explanation stating what kind of tool it is, what responsibility it owns in this pipeline, why it is included alongside the other tools, and which repository file(s) correspond to it

#### Scenario: Reader distinguishes overlapping storage and compute layers
- **WHEN** a reader compares Parquet, Iceberg, and SQLite or compares Spark and Flink in the documentation
- **THEN** the documentation clearly contrasts their distinct responsibilities (file format vs. versioned table layer vs. low-latency online database; batch/backfill engine vs. real-time event-time stream engine)

### Requirement: Step-by-step end-to-end data flow walkthrough
The documentation SHALL provide a sequential narrative and visual diagram tracing how data moves from `fixtures/events.jsonl` through every component so a beginner can easily follow the lifecycle of a gameplay event.

#### Scenario: Reader traces a player's events from raw input to final output
- **WHEN** a reader follows the "How everything works together" walkthrough
- **THEN** they can trace concrete demo events (such as Player 101's gameplay events) step by step from raw JSON lines → Spark 5-minute window aggregation → Iceberg versioned tables → Parquet export → Feast historical point-in-time join and SQLite online materialization → Flink streaming replay and parity check

### Requirement: Guided execution and output interpretation
The documentation SHALL explain what happens behind the scenes during `./run_batch.sh` and `./run_stream.sh` and how to read the resulting terminal output, while preserving existing runnable accuracy and interactive learning exercises.

#### Scenario: Beginner runs the batch and stream scripts while following along
- **WHEN** a reader executes `./run_batch.sh` followed by `./run_stream.sh` using the documentation
- **THEN** the documentation explains each sub-step being executed, explains why specific historical timestamps return values or `NaN`/`None` (not ready yet vs. matched window vs. expired TTL), explains why online values differ from historical values, and confirms what the final success messages mean
