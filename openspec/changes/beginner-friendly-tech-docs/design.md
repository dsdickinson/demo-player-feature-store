## Context

`player-feature-demo` is a self-contained local demonstration of a modern machine learning feature pipeline built with **Apache Spark**, **Apache Iceberg**, **Apache Parquet**, **Feast**, **SQLite**, and **Apache Flink**. Using seven synthetic gameplay events in `fixtures/events.jsonl`, it computes 5-minute windowed player features (`events_5m` and `score_5m`), serves them for historical training and low-latency online inference, and verifies batch/stream parity.

Currently, `README.md` (~80 lines) is structured as a terse reference for readers who already understand lakehouses, feature stores, and stream processing. Beginners encounter domain jargon—such as *Iceberg snapshots*, *point-in-time joins*, *TTL*, *materialization*, *tumbling windows*, and *watermarks*—without a clear explanation of what each technology actually is, what responsibility it owns, or how a single event travels through the pipeline.

Constraints:
- No runtime scripts, SQL queries, feature store configs, or fixture data should change—the demo already works locally and verifies itself via assertions.
- Explanations must remain beginner-accessible while staying technically accurate and preserving the repository's utility as a 5-minute walkthrough and interview study guide.

## Goals / Non-Goals

**Goals:**
- Provide a plain-English mental model of what an ML feature pipeline does and why training and live serving have different needs.
- Clearly define each technology in the stack (**Spark**, **Iceberg**, **Parquet**, **Feast**, **SQLite**, **Flink**), its specific responsibility in this demo, how it differs from neighboring tools, and which repo files implement it.
- Walk beginners step by step through the end-to-end journey of the demo data so every output table printed in the terminal makes immediate intuitive sense.
- Maintain a clean, scannable layout so beginners can follow along effortlessly from top to bottom.

**Non-Goals:**
- Changing any executable code (`spark_features.py`, `serve_features.py`, `feast_repo/`, `flink/`, `run_batch.sh`, `run_stream.sh`) or data (`fixtures/events.jsonl`).
- Writing deep production administration manuals or exhaustive API references for Spark, Iceberg, Feast, or Flink.

## Decisions

### 1. Consolidate the beginner guide directly in `README.md`
- **Choice**: Restructure and expand `README.md` as a single, cohesive, top-to-bottom guide rather than splitting explanations across separate `docs/*.md` files.
- **Rationale**: The repository is compact (~10 files total). A single well-organized `README.md` eliminates friction for newcomers—everything from "What problem are we solving?" to "What does each tool do?" to "Run it and read the output" lives in one linear narrative without requiring readers to hunt through sub-documents.
- **Alternatives considered**:
  - *Separate `docs/BEGINNER_GUIDE.md`*: Keeps `README.md` shorter, but hides essential context behind extra links and forces duplication of diagrams and run steps.

### 2. Use a progressive-disclosure narrative structure
- **Choice**: Organize `README.md` into six logical sections that build understanding layer by layer:
  1. **The Big Picture (Plain-English Overview)**: Explain raw gameplay events vs. aggregated 5-minute ML features, and why ML needs both *historical training lookups* (without peeking into the future) and *fast live lookups* (latest state right now).
  2. **Architecture Diagram**: Enhance the Mermaid flowchart with clear stage labels and friendly node descriptions showing how data branches into batch storage, feature serving, and stream verification.
  3. **Technology Stack & Responsibilities**: Present an at-a-glance summary table followed by clear, beginner-friendly profiles for each technology (**Spark**, **Iceberg**, **Parquet**, **Feast**, **SQLite**, **Flink**) covering:
     - *What it is* (in plain language)
     - *Its job in this project* (exact responsibilities)
     - *Why we need it* (e.g., Parquet vs. Iceberg, Spark vs. Flink, Offline vs. SQLite Online store)
     - *Where to look in the code*
  4. **How Everything Works Together (Follow the Data)**: Walk chronologically through the 7 events in `fixtures/events.jsonl` (12:01 to 12:15 UTC), tracing Player 101 and Player 202 from raw JSON → 5-minute windows → Iceberg table & Parquet export → Feast historical point-in-time join → SQLite online store → Flink streaming parity check.
  5. **Hands-On Walkthrough (Run & Follow Along)**: Guide the reader through environment setup, `./run_batch.sh`, and `./run_stream.sh`, breaking down what happens under the hood in each step and annotating how to read every output block.
  6. **Hands-On Experiments, Common Questions & Code Reading Order**: Retain and refine the interactive "Try two changes" exercises, Q&A table, guided file reading path, and official documentation links.
- **Alternatives considered**:
  - *Commands first, theory last*: Gets experienced users to `./run_batch.sh` slightly faster, but leaves beginners running opaque scripts without knowing what Spark, Iceberg, or Feast are doing. Including clear headings (and an optional quick-jump or concise opening) serves both audiences well.

### 3. Anchor unfamiliar concepts in concrete numbers from `fixtures/events.jsonl`
- **Choice**: Illustrate concepts like *tumbling windows*, *point-in-time joins*, *TTL*, *materialization*, *time travel*, and *watermarks* using the actual timestamps and scores from Player 101 (`7 + 12 = 19`, `20`, `4 + 30 = 34` / `12:15` vs `12:20` boundary!).
  - Note on exact Spark/Flink window boundaries in this repo: Spark `window(..., '5 minutes')` and Flink `TUMBLE(..., INTERVAL '5' MINUTE)` use `[start, end)` intervals (`[12:00, 12:05)`, `[12:05, 12:10)`, `[12:10, 12:15)`, `[12:15, 12:20)`), so an event at exact `12:05:00` (`e04`, `1735733100000`) lands in `[12:05, 12:10)` (window end `12:10`, score `20`), `e06` (`12:14:00`) lands in `[12:10, 12:15)` (window end `12:15`, score `4`), and `e07` (`12:15:00`) lands in `[12:15, 12:20)` (window end `12:20`, score `30`). Highlighting this exact windowing behavior makes the terminal numbers 100% transparent to beginners!
- **Rationale**: Beginners learn fastest when abstract terms map directly to small, countable numbers they can verify with their own eyes in the terminal output.

## Risks / Trade-offs

- **[Wall-of-text fatigue in a longer README]** → *Mitigation*: Use short paragraphs, tables, bullet lists, concrete examples, and clear visual hierarchy so readers can scan or read deeply at their own pace.
- **[Inaccurate window math or output mismatch]** → *Mitigation*: Derive every example timestamp and score directly from `fixtures/events.jsonl` (`1735732860000` through `1735733700000`) and verify against `spark_features.py` and `serve_features.py` assertions during implementation.
- **[Confusing local demo shortcuts with production architecture]** → *Mitigation*: Explicitly call out where the demo uses lightweight local equivalents (e.g., local JSONL file instead of Kafka, local SQLite instead of Redis/DynamoDB, Spark-exported Parquet directory for Feast's local FileSource) so beginners build both clarity on the demo and accurate intuition for real-world systems.
