## 1. Conceptual Introduction & Architecture Diagram

- [x] 1.1 Rewrite the opening of `README.md` with a plain-English explanation of what an ML feature pipeline does, what raw gameplay events vs. 5-minute player features are, and why historical training and live online serving have different needs
- [x] 1.2 Enhance the Mermaid architecture flowchart in `README.md` with clear, beginner-friendly labels and grouped flow paths (Batch & Storage, Feature Store Serving, and Streaming Parity Check)

## 2. Technology Stack & Responsibilities Guide

- [x] 2.1 Add an at-a-glance technology summary table in `README.md` mapping every tool (Apache Spark, Apache Iceberg, Apache Parquet, Feast, SQLite, Apache Flink) to its category, core responsibility, and relevant project files
- [x] 2.2 Write high-level, beginner-friendly responsibility profiles for each technology explaining what it is, what job it performs in this demo, and how overlapping layers differ (Parquet vs. Iceberg vs. SQLite; Spark batch vs. Flink streaming)

## 3. Step-by-Step Data Journey Walkthrough

- [x] 3.1 Add a "How Everything Works Together" narrative section in `README.md` that translates the 7 raw events in `fixtures/events.jsonl` into readable UTC timestamps and traces them into 5-minute `[start, end)` tumbling windows
- [x] 3.2 Walk through how those windowed features flow into Iceberg snapshots, Parquet export, Feast point-in-time historical joins (illustrating pre-window, matched window, and expired TTL lookups), SQLite online materialization, and Flink event-time replay comparison

## 4. Guided Execution, Experiments & Verification

- [x] 4.1 Update the `./run_batch.sh` and `./run_stream.sh` walkthrough sections in `README.md` to explain what each underlying command does and how a beginner should read every block of console output
- [x] 4.2 Review and refine the interactive experiments ("Try two changes"), common questions / interview drills, code reading order, and external documentation links so terminology aligns seamlessly with the beginner guide
- [x] 4.3 Verify every timestamp, window boundary, score calculation, file path, and Mermaid diagram syntax in README.md against fixtures/events.jsonl, spark_features.py, serve_features.py, feast_repo/, and flink/
