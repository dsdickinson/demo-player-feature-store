# Player Activity Feature Pipeline

Build and demo an ML feature pipeline with **Spark, Iceberg, Feast, and Flink**. Seven synthetic gameplay events produce two features per player and five-minute window: event count and total score. An interview walkthrough takes about five minutes once the dependencies are installed.

```mermaid
flowchart TD
    Events[Gameplay events] --> Spark[Spark batch job]
    Spark --> Iceberg[Iceberg events and feature tables]
    Iceberg --> Parquet[Parquet feature export]
    Parquet --> Feast[Feast]
    Feast --> Train[Historical training rows]
    Feast --> SQLite[SQLite online store]
    Events --> Flink[Flink event-time replay]
    Iceberg --> Compare[Window parity check]
    Flink --> Compare
```

Spark is the batch and backfill engine. Iceberg stores versioned tables. Feast uses the Spark-exported Parquet for training retrieval and materializes the latest per-player feature into SQLite. Flink uses the same fixture to run an event-time streaming job and compares its output with Spark. Its output is used for the parity check. Feast reads the Spark path throughout this demo.

## Run the batch path

Use Python 3.12, JDK 17 or 21, Bash, and curl. The project is designed to run locally on an Apple Silicon Mac, with no cloud credentials or external services. If you have multiple JDKs on macOS, `export JAVA_HOME=$(/usr/libexec/java_home -v 17)` selects JDK 17.

From the extracted project folder:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
./run_batch.sh
```

The first run downloads PySpark and caches the pinned Iceberg runtime JAR under `build/`. To use an existing copy of that JAR, run `ICEBERG_JAR=/absolute/path/to/the.jar ./run_batch.sh`. Generated data, the Feast registry and SQLite state live under `build/`.

### What to show

1. **Spark + Iceberg.** The job writes Iceberg tables for raw events and windowed features, reads the stored feature table back, prints six rows and shows its snapshots. On a second run it also reads the prior snapshot with `VERSION AS OF`.
2. **Feast historical retrieval.** Player 101 at 12:04 UTC has no ready feature. At 12:06, Feast returns the 12:05 window with two events and a total score of 19. At 12:11, it returns the 12:10 window with one event and a score of 20. At 13:21, the newest 12:20 feature is beyond the one-hour TTL, so the feature is missing again. The script keeps all prediction rows visible with a left join because this local file backend can omit unmatched rows.
3. **Feast online retrieval.** After materialization, player 101 returns one event and a score of 30. Player 202 returns one event and a score of 10. Both lookups use the same Feast FeatureService as training retrieval. The SQLite lookup is a read of the latest materialized record.

The batch path ends with `Feast checks passed.`

## Run the Flink replay

After the batch path, start Docker Desktop and run:

```bash
./run_stream.sh
```

Alternatively, unpack the Apache Flink 1.20.3 Scala 2.12 distribution from the [Apache Flink archive](https://archive.apache.org/dist/flink/flink-1.20.3/) and run `FLINK_HOME=/absolute/path/to/flink-1.20.3 ./run_stream.sh`. For the native Flink route, use JDK 17 as the common version for Spark and Flink.

The Flink SQL client runs in streaming mode, assigns event time from the payload, declares a 10-second out-of-orderness watermark, and groups events into five-minute tumbling windows. The file is a bounded replay, so the end of input flushes the final windows. The script compares the contents of every output row with the Spark reference regardless of order. Expect `Flink and Spark agree on all 6 feature rows.`

## Try two changes

1. Move player 101's 12:06 prediction in `serve_features.py` to exactly 12:05. Before rerunning `python serve_features.py`, predict whether the window is available at equality. The historical lookup still returns two events and 19 points. Restore the original timestamp after checking.
2. Change event `e07` in the fixture from 30 to 31 points. Update the online expectation in `serve_features.py` to match, then rerun both scripts. The current score is 31, Iceberg time travel still shows 30 in the previous snapshot, and Flink still matches Spark. Restore the fixture and expectation, then rerun the batch path if you want to demo the original values.

## Interview drills

| Question | Answer to demonstrate |
| --- | --- |
| How do you prevent training leakage? | Use window end as the feature timestamp and join as of each prediction timestamp. Never serve a later window to an earlier training example. With real late deliveries, track when each feature version became available as well. |
| Why use Iceberg when the files are Parquet? | Parquet is the file format. Iceberg adds table metadata and snapshots, making it possible to pin a reproducible version and query older data. Run the batch path twice to show the earlier snapshot. |
| Why do the online and historical queries return different values for player 101? | The historical query asks what was available at 12:06. Online lookup reads the latest materialized row, which represents the window ending at 12:20. |
| What does the Flink watermark do? | It tells the engine how far event time has progressed so it can close windows. An event at exactly 12:05 goes into the window ending at 12:10. Replay parity covers the provided fixture. For a real late-event drill, pace an unbounded source so watermarks advance before injecting a late record. |
| How would you connect this in production? | Use Kafka for ingestion and a shared Iceberg catalog for durable history. Keep Spark for backfills. For low-latency serving, pick a Flink publication path into the online layer and define deduplication, update ordering, and reconciliation with historical features. |

## Read the code in this order

- `fixtures/events.jsonl` and `spark_features.py` for event boundaries, batch calculation, and Iceberg snapshots.
- `feast_repo/features.py` and `serve_features.py` for feature registration, point-in-time joins, materialization, and online retrieval.
- `flink/windows.sql` and `flink/compare.py` for event-time windows and batch/stream parity.

## Documentation

- [Iceberg Spark quickstart](https://iceberg.apache.org/spark-quickstart/)
- [Feast point-in-time joins](https://docs.feast.dev/v0.49-branch/getting-started/concepts/point-in-time-joins)
- [Feast SQLite online store](https://docs.feast.dev/v0.49-branch/reference/online-stores/sqlite)
- [Flink SQL windowing table-valued functions](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/queries/window-tvf/)
