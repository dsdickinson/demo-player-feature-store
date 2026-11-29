"""Check that the two engines compute the same rows for the demo replay."""
import re
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PRINT_ROW = re.compile(r"\+I\[(-?\d+),\s*(-?\d+),\s*(-?\d+),\s*(-?\d+)\]")


def main():
    spark_rows = Counter(
        tuple(map(int, line.split("\t")))
        for line in (ROOT / "build/spark-windows.tsv").read_text().splitlines()
    )
    flink_rows = Counter(
        tuple(map(int, row)) for row in PRINT_ROW.findall(Path(sys.argv[1]).read_text())
    )
    if not spark_rows or spark_rows != flink_rows:
        raise SystemExit(
            f"Window mismatch (player, window end epoch ms, count, score).\n"
            f"Only in Spark: {dict(spark_rows - flink_rows)}\n"
            f"Only in Flink: {dict(flink_rows - spark_rows)}"
        )
    print(f"Flink and Spark agree on all {sum(flink_rows.values())} feature rows.")


if __name__ == "__main__":
    main()
