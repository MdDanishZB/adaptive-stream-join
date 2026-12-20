#!/usr/bin/env bash
# Starts this container's Hadoop daemons. If one dies, the container stops, so failures are visible.
set -euo pipefail
case "${1:-}" in
  master)
    [[ -d /data/name/current ]] || hdfs namenode -format -nonInteractive
    hdfs namenode & yarn resourcemanager & ;;
  worker)
    hdfs datanode & yarn nodemanager & ;;
  *) exec "$@" ;;
esac
trap 'kill $(jobs -p) 2>/dev/null' TERM INT
wait -n
