#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

if [[ ! -s build/spark-windows.tsv ]]; then
    echo "Run ./run_batch.sh first to produce the Spark reference rows." >&2
    exit 1
fi

if [[ -n "${FLINK_HOME:-}" ]]; then
    "$FLINK_HOME/bin/sql-client.sh" -f flink/windows.sql 2>&1 | tee build/flink.log
else
    docker run --rm \
        --mount "type=bind,source=$PWD,target=/demo,readonly" \
        --workdir /demo \
        --entrypoint /opt/flink/bin/sql-client.sh \
        flink:1.20.3-scala_2.12-java17 -f flink/windows.sql 2>&1 | tee build/flink.log
fi

python flink/compare.py build/flink.log
