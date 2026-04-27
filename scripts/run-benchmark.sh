#!/usr/bin/env bash
set -euo pipefail

docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  --properties-file /opt/spark/conf/spark-defaults.conf \
  /opt/spark/jobs/benchmark_aqe.py
