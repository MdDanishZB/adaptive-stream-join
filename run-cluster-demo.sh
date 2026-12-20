#!/usr/bin/env bash
# Runs the demo on a small Hadoop cluster in Docker: HDFS for storage, YARN for resources, and one
# Spark executor on each of two workers. Needs Docker Desktop running, with at least 7 GB of memory.
#   ./run-cluster-demo.sh         start everything and follow the demo's output
#   ./run-cluster-demo.sh stop    stop and remove the cluster
set -euo pipefail
cd "$(dirname "$0")"
compose() { docker compose -f docker/compose.yaml "$@"; }

docker info >/dev/null 2>&1 || { echo "Docker is not running. Open Docker Desktop, wait until it is ready, and try again." >&2; exit 1; }
if [[ "${1:-}" == stop ]]; then compose down; exit; fi
[[ $# -eq 0 ]] || { echo "Usage: ./run-cluster-demo.sh [stop]" >&2; exit 1; }

PORT="${DEMO_PORT:-8080}"
if lsof -nP -iTCP:"$PORT" -sTCP:LISTEN >/dev/null 2>&1 && [[ -z "$(compose ps -q demo 2>/dev/null)" ]]; then
  echo "Port $PORT is in use, probably by the local demo. Stop it first: both would compete for this laptop anyway." >&2
  exit 1
fi

echo "Building..."
./sbt --error demo/stageCluster
compose build --quiet master
echo "Starting HDFS and YARN (about 30 seconds)..."
compose up -d --force-recreate --wait master worker1 worker2
compose up -d --no-deps --force-recreate demo
echo "
  Dashboard: http://localhost:$PORT
  YARN:      http://localhost:8088
  HDFS:      http://localhost:9870

  Ctrl-C stops showing output but leaves the cluster running.
  To stop the cluster: ./run-cluster-demo.sh stop
"
compose logs -f demo
