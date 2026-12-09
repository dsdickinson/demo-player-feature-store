# Player Activity Feature Pipeline

Build and explore a complete Machine Learning (ML) feature pipeline locally using **Apache Spark, Apache Iceberg, Apache Parquet, Feast, SQLite, and Apache Flink**. No cloud accounts or external services are required, and a full walkthrough takes about five minutes once dependencies are installed.

## What This Project Does (In Plain English)

Imagine you run an online game. Every time a player scores points, the game records a **raw gameplay event** (who played, when it happened, and how many points they earned).

Raw events arrive one by one, which isn't directly useful to a machine learning model—for example, a model predicting whether a player is on a hot streak or about to quit. Instead, ML models need **features**: summarized, measurable signals computed from raw data. In this project, seven synthetic gameplay events are turned into two 5-minute summary features per player:

- **`events_5m`**: How many gameplay events the player generated in a 5-minute window.
- **`score_5m`**: The total score the player earned in that 5-minute window.

Building features for machine learning requires solving **two very different problems** without letting the numbers drift apart:

1. **Historical Training (Looking Back in Time)**: Data scientists train models on thousands of past examples. For a past moment (say, `12:06 UTC`), the pipeline must return *only* the features that had already finished by `12:06`—never peeking at `12:10` or `12:20` data (which would cause **training leakage**, or "cheating by seeing the future").
2. **Online Serving (Answering Right Now)**: When a real player is actively in a match, the live app cannot wait seconds for a big data cruncher. It needs a fast database holding just the **latest known feature values** for that player in milliseconds.

This repository shows how modern data and ML tools divide up those responsibilities cleanly—and how a streaming engine (**Flink**) can process the exact same events in event-time windows and arrive at the exact same answers as a batch engine (**Spark**).

## Architecture at a Glance

```mermaid
flowchart TD
    subgraph Input["1. Raw Input"]
        Events["Gameplay Events JSONL (fixtures/events.jsonl)"]
    end

    subgraph Batch["2. Batch Compute & Versioned Storage"]
        Spark["Apache Spark (5-min batch aggregation)"]
        Iceberg["Apache Iceberg (Versioned tables & snapshots)"]
        Parquet["Apache Parquet (Columnar feature files)"]
    end

    subgraph Serving["3. Feature Store & Serving"]
        Feast["Feast Feature Store (Shared feature definitions)"]
        Train["Historical Training Rows (Point-in-time accurate joins)"]
        SQLite["SQLite Online Store (Latest features per player)"]
    end

    subgraph Stream["4. Streaming Parity Check"]
        Flink["Apache Flink (Event-time stream replay)"]
        Compare["Parity Checker (Verifies Flink == Spark)"]
    end

    Events --> Spark
    Spark --> Iceberg
    Iceberg --> Parquet
    Parquet --> Feast
    Feast --> Train
    Feast --> SQLite
    Events --> Flink
    Spark --> Compare
    Flink --> Compare
```

## Meet the Technology Stack & Their Responsibilities

If you are new to data engineering or MLOps, seeing six technologies in a small project can feel intimidating. Each piece exists because it owns **one clear job**:

| Technology | Category | Core Responsibility in This Demo | Repo Files |
| --- | --- | --- | --- |
| **Apache Spark** | Batch compute engine | Reads raw events, groups them into 5-minute windows, computes counts & scores, and writes outputs. | `spark_features.py`, `run_batch.sh` |
| **Apache Iceberg** | Versioned table format | Wraps stored tables with metadata and **snapshots** so you can track history and query older versions ("time travel"). | `spark_features.py`, `run_batch.sh` |
| **Apache Parquet** | Columnar file format | Stores typed, compressed tabular data on disk (inside Iceberg and in the standalone export for Feast). | `spark_features.py`, `feast_repo/features.py` |
| **Feast** | ML feature store | Defines features once, prevents future data leakage during historical training joins, and serves live features consistently. | `feast_repo/features.py`, `feast_repo/feature_store.yaml`, `serve_features.py` |
| **SQLite** | Online key-value store | Holds **only the latest** feature row per `player_id` for fast live predictions. | `feast_repo/feature_store.yaml`, `serve_features.py` |
| **Apache Flink** | Stream compute engine | Replays the same events as a live event-time stream using watermarks and verifies its 5-minute windows match Spark. | `flink/windows.sql`, `flink/compare.py`, `run_stream.sh` |

### What Each Piece Does in Detail

#### 1. Apache Spark — *The Batch & Backfill Calculator*
- **What it is**: A data processing engine built to crunch large collections of historical records ("batches") using SQL or Python.
- **Responsibilities here**: Spark reads all seven raw JSON events from `fixtures/events.jsonl`, groups them by `player_id` and 5-minute time buckets, and computes `events_5m` and `score_5m`. It saves the raw events and computed features into Iceberg tables, exports a Parquet folder (`build/feast_features`) for Feast, and writes a simple tab-separated reference file (`build/spark-windows.tsv`) for the parity check.

#### 2. Apache Iceberg — *Version Control ("Git") for Data Tables*
- **What it is**: An open table layer that sits on top of raw data files so they behave like full SQL tables with atomic updates and version history.
- **Responsibilities here**: Manages two tables in `build/warehouse`: `demo.gameplay.events` and `demo.gameplay.player_activity`. Every time Spark writes to the table, Iceberg records an immutable **snapshot**. If data changes tomorrow, you can still run `SELECT ... VERSION AS OF <snapshot_id>` to inspect the exact feature values from an earlier run.

#### 3. Apache Parquet — *The High-Speed Storage File Format*
- **What it is**: A column-oriented file format optimized for analytics. Unlike plain JSON or CSV text files, Parquet stores column types (such as 64-bit integers and microsecond timestamps) compactly on disk.
- **Responsibilities here**: Serves as the physical file format underneath Iceberg's tables and as the standalone feature export (`build/feast_features`) read by Feast's local offline store.

#### 4. Feast — *The ML Feature Store (Traffic Controller & Timekeeper)*
- **What it is**: An ML feature store. Importantly, **Feast does not compute the 5-minute sums itself** in this architecture—Spark computes them, and Feast governs how ML models safely read them.
- **Responsibilities here**:
  - **Shared Registry (`feast apply`)**: Registers a single definition of `player_activity` (`events_5m`, `score_5m`, keyed by `player_id` with a 1-hour freshness limit or **TTL**) into `build/registry.db`.
  - **Historical Training Retrieval**: Performs **point-in-time joins**. When given a list of past `(player_id, prediction_timestamp)` pairs, Feast looks backward from each timestamp to find the latest feature window that had *already finished* (and hadn't expired past the 1-hour TTL), guaranteeing zero future data leakage.
  - **Materialization & Online Serving**: Pushes the newest feature values per player into SQLite (`materialize`) and fetches them by `player_id` (`get_online_features`) using the exact same `player_scoring` FeatureService used during training.

#### 5. SQLite — *The Fast Online Lookup Database*
- **What it is**: A lightweight, single-file database (`build/online.db`). In cloud production you would typically configure Redis, DynamoDB, or Bigtable here, while SQLite lets everything run locally with zero setup.
- **Responsibilities here**: Stores **only the most recent** `events_5m` and `score_5m` values for each player. Live applications query SQLite (through Feast) by `player_id` for instant reads instead of scanning historical Parquet files.

#### 6. Apache Flink — *The Real-Time Stream Processor*
- **What it is**: A stateful streaming engine designed to process events continuously one by one as they happen, tracking progress via **event time** (the timestamp inside each event payload) rather than the computer's wall clock.
- **Responsibilities here**: Reads `fixtures/events.jsonl` in streaming mode (`flink/windows.sql`), tracks event-time progress with a **watermark** (a 10-second allowance for slightly out-of-order events before closing a window), and emits 5-minute tumbling windows. Finally, `flink/compare.py` checks that Flink's streaming calculation matches Spark's batch calculation on every single row. *(Note: Throughout this demo, Feast reads from the Spark batch export; Flink's output is used to prove batch/stream window parity.)*

### Quick Comparison: Why Not Use Just One Tool?

- **Parquet vs. Iceberg vs. SQLite**:
  - **Parquet** is how columns are packed inside individual files on disk.
  - **Iceberg** organizes many Parquet files into a versioned SQL table with snapshots and time travel.
  - **SQLite** holds only the *latest single row per player* for fast key-based lookups during live inference.
- **Spark vs. Flink**:
  - **Spark** excels at batch processing and historical backfills—recomputing months of past gameplay in bulk when you invent a new feature.
  - **Flink** excels at continuous streaming—updating 5-minute windows on the fly as live gameplay events arrive. Running compatible window logic in both prevents **batch/stream skew** (where live features accidentally behave differently from historical backfilled features).

## How Everything Works Together (Follow the Data Step by Step)

Before running a single command, you can trace the entire demo on paper. Everything starts with seven gameplay events on **January 1, 2025 (UTC)** inside `fixtures/events.jsonl`.

### Step 1: Raw Gameplay Events (`fixtures/events.jsonl`)

Each JSON line has an `event_id`, `player_id`, `event_ms` (epoch milliseconds), and `score`. Both Spark and Flink group events into non-overlapping 5-minute **tumbling windows** using `[start, end)` boundaries—meaning the start minute is **included** and the end minute is **excluded** (so an event at exact `12:05:00` goes into `[12:05, 12:10)`, not `[12:00, 12:05)`):

| Event ID | Player | Event Time (UTC) | Score | 5-Min Window `[start, end)` |
| --- | --- | --- | --- | --- |
| `e01` | `101` | `12:01:00` | `7` | `[12:00, 12:05)` |
| `e02` | `202` | `12:02:00` | `6` | `[12:00, 12:05)` |
| `e03` | `101` | `12:04:00` | `12` | `[12:00, 12:05)` |
| `e04` | `101` | `12:05:00` | `20` | `[12:05, 12:10)` |
| `e05` | `202` | `12:10:00` | `10` | `[12:10, 12:15)` |
| `e06` | `101` | `12:14:00` | `4` | `[12:10, 12:15)` |
| `e07` | `101` | `12:15:00` | `30` | `[12:15, 12:20)` |

### Step 2: Spark Computes 6 Feature Rows & Saves to Iceberg + Parquet

`spark_features.py` sums up each player's activity per 5-minute window and sets `event_timestamp` to the **window end**. Why the window end? Because the full 5-minute score isn't known—and must not be visible to an ML model—until that 5-minute window closes!

| Player | Window `[start, end)` | `event_timestamp` (Window End) | `events_5m` | `score_5m` | How It Was Calculated |
| --- | --- | --- | --- | --- | --- |
| `101` | `[12:00, 12:05)` | `12:05:00` | `2` | `19` | `e01 (7) + e03 (12)` |
| `202` | `[12:00, 12:05)` | `12:05:00` | `1` | `6` | `e02 (6)` |
| `101` | `[12:05, 12:10)` | `12:10:00` | `1` | `20` | `e04 (20)` |
| `101` | `[12:10, 12:15)` | `12:15:00` | `1` | `4` | `e06 (4)` |
| `202` | `[12:10, 12:15)` | `12:15:00` | `1` | `10` | `e05 (10)` |
| `101` | `[12:15, 12:20)` | `12:20:00` | `1` | `30` | `e07 (30)` |

Spark writes these 6 rows into **Iceberg** (`demo.gameplay.player_activity`, creating a versioned snapshot), exports a **Parquet** copy to `build/feast_features` for Feast, and saves `build/spark-windows.tsv` for the Flink comparison.

### Step 3: Feast Builds a Historical Training Dataset (Point-in-Time Join)

Next, `serve_features.py` pretends we are training an ML model on five past moments and asks Feast: *"What were each player's latest valid features at these exact timestamps?"* Remember that `feast_repo/features.py` sets `ttl=timedelta(hours=1)`, so features older than 1 hour expire:

| Player | Prediction Timestamp | Returned `events_5m` | Returned `score_5m` | Why Feast Returned This |
| --- | --- | --- | --- | --- |
| `101` | `12:04:00` | `NaN` (missing) | `NaN` (missing) | **No future leakage**: the first window ends at `12:05:00`, so nothing is ready at `12:04:00`. |
| `101` | `12:06:00` | `2` | `19` | Matches the `[12:00, 12:05)` window that closed at `12:05:00`. |
| `101` | `12:11:00` | `1` | `20` | A newer window closed at `12:10:00`, replacing the `12:05:00` values. |
| `202` | `12:11:00` | `1` | `6` | Player 202's next window won't close until `12:15:00`, so `12:05:00` is still their newest finished window. |
| `101` | `13:21:00` | `NaN` (missing) | `NaN` (missing) | **TTL expired**: Player 101's newest window (`12:20:00`) is 1 hour and 1 minute old—past the 1-hour freshness limit. |

### Step 4: Feast Materializes the Latest Values into SQLite for Online Serving

Still in `serve_features.py`, calling `store.materialize(12:00 → 12:21)` tells Feast to load the **most recent feature row per player** into **SQLite** (`build/online.db`). When a live game server calls `store.get_online_features(...)` with just player IDs (no timestamp needed), SQLite immediately returns:

- **Player `101`** → `events_5m = 1`, `score_5m = 30` (from their latest window ending at `12:20:00`)
- **Player `202`** → `events_5m = 1`, `score_5m = 10` (from their latest window ending at `12:15:00`)

### Step 5: Flink Replays the Stream & Verifies Window Parity

Finally, `flink/windows.sql` reads the same `fixtures/events.jsonl` file in streaming mode. It extracts `event_time` from `event_ms`, applies a 10-second watermark (`event_time - INTERVAL '10' SECOND`), and computes 5-minute tumbling windows. When the bounded replay finishes, Flink flushes the final open windows and `flink/compare.py` confirms that all **6 streaming rows** match Spark's batch rows (`build/spark-windows.tsv`) regardless of arrival order.

## Hands-On Walkthrough: Run & Follow Along

### Prerequisites

- **Python 3.12**, **JDK 17 or 21**, **Bash**, and **curl**.
- **Docker Desktop** (for the Flink step, or a local Apache Flink 1.20.3 download).
- Everything runs locally (tested on Apple Silicon macOS) with no cloud credentials or external servers.
- *Tip for macOS users with multiple Java versions*: run `export JAVA_HOME=$(/usr/libexec/java_home -v 17)` to select JDK 17.

### Part 1: Run the Batch & Feature Store Path (`./run_batch.sh`)

From the project folder, create a virtual environment, install dependencies (`pyspark` and `feast`), and run the batch script:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
./run_batch.sh
```

#### What `./run_batch.sh` Does Behind the Scenes

1. **Caches the Iceberg JAR**: On the first run, downloads `iceberg-spark-runtime-4.0_2.13-1.10.0.jar` into `build/` so Spark can read and write Iceberg tables. *(If you already have the JAR locally, you can pass `ICEBERG_JAR=/absolute/path/to/the.jar ./run_batch.sh`.)* All generated data, the Feast registry (`build/registry.db`), and SQLite (`build/online.db`) stay neatly inside `build/`.
2. **Runs `python spark_features.py`**: Computes the 5-minute windows in Spark, writes the Iceberg tables under `build/warehouse`, exports Parquet files to `build/feast_features`, and writes `build/spark-windows.tsv`.
3. **Runs `feast -c feast_repo apply`**: Registers the `player` entity, `player_activity` feature view, and `player_scoring` feature service from `feast_repo/features.py` into `build/registry.db` and initializes SQLite (`build/online.db`).
4. **Runs `python serve_features.py`**: Executes the historical point-in-time training query, materializes the latest features into SQLite, queries the online store, and verifies all results with assertions.

#### How to Read the Console Output

1. **Spark + Iceberg Feature Table & Snapshots**:
   - First, Spark prints the 6 rows stored in `demo.gameplay.player_activity` (matching Step 2 above).
   - Next, it prints `Iceberg feature table snapshots:` showing the `committed_at` timestamp and `snapshot_id`.
   - *Try running `./run_batch.sh` a second time!* When two or more snapshots exist, `spark_features.py` automatically demonstrates **Iceberg time travel** by querying the *previous* snapshot with `VERSION AS OF <previous_snapshot_id>`.
2. **Feast Historical Retrieval (`Training features at each prediction timestamp (UTC)`)**:
   - Displays the 5 historical training lookups: `NaN` at `12:04` (window not finished yet), `(2, 19)` at `12:06`, `(1, 20)` for Player 101 and `(1, 6)` for Player 202 at `12:11`, and `NaN` at `13:21` (past the 1-hour TTL).
   - *Code detail*: Because Feast's local file backend can omit unmatched timestamps, `serve_features.py` performs a pandas `left` join against the requested examples so the `NaN` rows stay clearly visible in your terminal.
3. **Feast Online Retrieval (`Latest materialized features`)**:
   - After materializing into SQLite, Feast looks up the newest record for each player using the exact same `player_scoring` FeatureService as training: Player `101` returns `(1, 30)` and Player `202` returns `(1, 10)`.
   - The script finishes with **`Feast checks passed.`**

### Part 2: Run the Flink Streaming Replay (`./run_stream.sh`)

After running `./run_batch.sh` (which produces `build/spark-windows.tsv`), start Docker Desktop and run:

```bash
./run_stream.sh
```

*(Alternative without Docker: unpack the Apache Flink 1.20.3 Scala 2.12 archive from the [Apache Flink archive](https://archive.apache.org/dist/flink/flink-1.20.3/), use JDK 17 for both Spark and Flink, and run `FLINK_HOME=/absolute/path/to/flink-1.20.3 ./run_stream.sh`.)*

#### What `./run_stream.sh` Does & How to Read the Output

1. **Runs Flink SQL (`flink/windows.sql`)**: Launches the Flink SQL Client in `streaming` mode against `fixtures/events.jsonl`. Flink extracts `event_time` from `event_ms`, tracks progress with a 10-second out-of-orderness watermark, and groups events into 5-minute tumbling windows. Because a file replay has an end, reaching end-of-input flushes the remaining open windows. Flink prints changelog insert lines like `+I[101, 1735733100000, 2, 19]`, which the script saves to `build/flink.log`.
2. **Runs Parity Verification (`python flink/compare.py build/flink.log`)**: Parses Flink's `+I[...]` output rows and compares every `(player_id, window_end_ms, events_5m, score_5m)` tuple against Spark's `build/spark-windows.tsv` regardless of row order.
3. Expect the final confirmation: **`Flink and Spark agree on all 6 feature rows.`**

## Try Two Hands-On Experiments

Once you have seen both scripts pass, try modifying the inputs to test your mental model:

1. **Test exact window-boundary timing in Feast**:
   - Open `serve_features.py` and change Player 101's `12:06:00` prediction timestamp to exactly `12:05:00`.
   - Before running `python serve_features.py`, predict what happens: is a window whose `event_timestamp` is `12:05:00` already available at `12:05:00`?
   - Run `python serve_features.py`: it passes! Feast's point-in-time join includes features whose timestamp is `<=` the prediction timestamp (`2` events and `19` points). Restore `12:06:00` afterward.
2. **Watch Iceberg time travel & Flink parity after changing raw data**:
   - Open `fixtures/events.jsonl` and change event `e07`'s score from `30` to `31`.
   - In `serve_features.py`, update the expected online score `[30, 10]` to `[31, 10]`, then rerun `./run_batch.sh` and `./run_stream.sh`.
   - Notice three things: Player 101's latest online score is now `31`, **Iceberg time travel** (`VERSION AS OF`) still shows `30` in the previous snapshot, and **Flink** automatically agrees with Spark on the updated `31` row! Restore `30` in both files and rerun `./run_batch.sh` when finished.

## Common Questions & Interview Drills

| Question | Clear Explanation & How to Demonstrate It |
| --- | --- |
| **How do you prevent training leakage?** | Stamp every windowed feature with its **window end** (`event_timestamp`), and use Feast's point-in-time join so each training example only sees windows that finished at or before that prediction timestamp. *(In production with delayed data pipelines, you also track when each row arrived in storage.)* |
| **Why use Iceberg when the files are already Parquet?** | Parquet is just a file format. Iceberg adds table metadata and atomic **snapshots** on top of Parquet files, letting you pin reproducible training datasets and query older versions (`VERSION AS OF`). Run `./run_batch.sh` twice to demonstrate snapshot history. |
| **Why do historical and online queries return different values for Player 101?** | They answer different questions! The historical query asks *"What did we know about Player 101 back at 12:06?"* (`19` points from the `12:05` window). The online query asks *"What is Player 101's latest state right now?"* (`30` points from the `12:20` window stored in SQLite). |
| **What does the Flink watermark actually do?** | In live streams, events can arrive slightly out of order. A **watermark** (`event_time - 10 seconds`) is Flink's moving clock saying *"I assume no more events older than time T will arrive, so it is safe to close and emit any window ending at or before T."* *(For an unbounded late-event test, you would stream events over Kafka/sockets so watermarks advance in real time before sending a late event.)* |
| **How would this look in real production?** | Replace `fixtures/events.jsonl` with **Kafka** for live event ingestion, use a shared **Iceberg catalog** (like REST, Glue, or Nessie) on object storage (S3/GCS), and swap **SQLite** for **Redis** or **DynamoDB**. Keep Spark for historical backfills, and add a Flink sink to publish low-latency streaming updates to the online store (with deduplication and ordering rules). |

## Suggested Code Reading Order

Every file in this repository is short (under 100 lines). Read them in this order to see how the concepts map directly to code:

1. **`fixtures/events.jsonl` and `spark_features.py`** — Raw event schema, 5-minute batch window SQL, Parquet export, and Iceberg snapshot time travel (`92` lines).
2. **`feast_repo/feature_store.yaml`, `feast_repo/features.py`, and `serve_features.py`** — Feature store configuration, entity/feature definitions with 1-hour TTL, point-in-time historical joins, SQLite materialization, and online lookups (`~95` lines combined).
3. **`flink/windows.sql` and `flink/compare.py`** — Streaming event-time table definition, 10-second watermark, 5-minute `TUMBLE` window SQL, and batch/stream parity verification (`~60` lines combined).

## Further Reading & Official Documentation

- [Apache Iceberg Spark Quickstart](https://iceberg.apache.org/spark-quickstart/)
- [Feast Point-in-Time Joins](https://docs.feast.dev/v0.49-branch/getting-started/concepts/point-in-time-joins)
- [Feast SQLite Online Store](https://docs.feast.dev/v0.49-branch/reference/online-stores/sqlite)
- [Apache Flink SQL Windowing Table-Valued Functions (TVFs)](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/queries/window-tvf/)
