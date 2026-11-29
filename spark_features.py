"""Compute five-minute player features and publish a Feast-readable projection."""
import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructType

ROOT = Path(__file__).resolve().parent
RAW_TABLE = "demo.gameplay.events"
FEATURE_TABLE = "demo.gameplay.player_activity"
EVENT_SCHEMA = (
    StructType()
    .add("event_id", StringType())
    .add("player_id", LongType())
    .add("event_ms", LongType())
    .add("score", LongType())
)


def main():
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("player-feature-demo")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.sql.catalog.demo", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.demo.type", "hadoop")
        .config("spark.sql.catalog.demo.warehouse", (ROOT / "build/warehouse").as_uri())
        .config("spark.jars", os.environ["ICEBERG_JAR"])
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.gameplay")
        (
            spark.read.schema(EVENT_SCHEMA)
            .option("mode", "FAILFAST")
            .json(str(ROOT / "fixtures/events.jsonl"))
            .writeTo(RAW_TABLE)
            .using("iceberg")
            .createOrReplace()
        )
        features = spark.sql(f"""
            SELECT
                player_id,
                window(timestamp_millis(event_ms), '5 minutes').end AS event_timestamp,
                count(*) AS events_5m,
                sum(score) AS score_5m
            FROM {RAW_TABLE}
            GROUP BY player_id, window(timestamp_millis(event_ms), '5 minutes')
        """)
        features.writeTo(FEATURE_TABLE).using("iceberg").createOrReplace()

        stored = spark.table(FEATURE_TABLE)
        ordered = stored.orderBy("event_timestamp", "player_id")
        ordered.show(truncate=False)
        rows = ordered.selectExpr(
            "player_id", "unix_millis(event_timestamp)", "events_5m", "score_5m"
        ).collect()
        with (ROOT / "build/spark-windows.tsv").open("w") as output:
            for row in rows:
                print(*row, sep="\t", file=output)

        (
            stored.coalesce(1).write.mode("overwrite")
            .parquet(str(ROOT / "build/feast_features"))
        )
        print("Iceberg feature table snapshots:")
        snapshots = spark.sql(f"""
            SELECT committed_at, snapshot_id, operation
            FROM {FEATURE_TABLE}.snapshots
            ORDER BY committed_at DESC
        """)
        snapshots.show(truncate=False)
        recent = snapshots.take(2)
        if len(recent) == 2:
            previous_id = recent[1].snapshot_id
            print(f"Player 101 in the previous Iceberg snapshot ({previous_id}):")
            spark.sql(f"""
                SELECT event_timestamp, events_5m, score_5m
                FROM {FEATURE_TABLE} VERSION AS OF {previous_id}
                WHERE player_id = 101
                ORDER BY event_timestamp
            """).show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
