#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

mkdir -p build
if [[ -z "${ICEBERG_JAR:-}" ]]; then
    iceberg_artifact=iceberg-spark-runtime-4.0_2.13
    iceberg_version=1.10.0
    ICEBERG_JAR="$PWD/build/$iceberg_artifact-$iceberg_version.jar"
    if [[ ! -s "$ICEBERG_JAR" ]]; then
        jar_tmp=$(mktemp "$PWD/build/iceberg.XXXXXX")
        trap 'rm -f "$jar_tmp"' EXIT
        curl --fail --silent --show-error --location --retry 2 \
            "https://repo.maven.apache.org/maven2/org/apache/iceberg/$iceberg_artifact/$iceberg_version/$iceberg_artifact-$iceberg_version.jar" \
            --output "$jar_tmp"
        mv -f "$jar_tmp" "$ICEBERG_JAR"
    fi
fi
export ICEBERG_JAR
export SPARK_LOCAL_IP="${SPARK_LOCAL_IP:-127.0.0.1}"

python spark_features.py
feast -c feast_repo apply
python serve_features.py
