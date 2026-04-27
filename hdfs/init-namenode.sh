#!/bin/bash
set -euo pipefail

if [ ! -d "/hadoop/dfs/name/current" ]; then
  echo "[namenode] formatting HDFS NameNode..."
  hdfs namenode -format -force -nonInteractive
fi

echo "[namenode] starting NameNode..."
exec hdfs namenode
