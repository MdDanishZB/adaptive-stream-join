#!/usr/bin/env bash
# Builds if anything changed, then starts the demo. Needs Java 17 or 21; no Docker and no network
# once it has been built.
set -euo pipefail
cd "$(dirname "$0")"
ARGS=demo/target/launch.args
if [[ ! -f "$ARGS" || -n "$(find build.sbt core/src/main spark-jobs/src/main demo/src/main -newer "$ARGS" -print -quit)" ]]; then
  echo "Building (the first time downloads Spark and can take a few minutes)..."
  ./sbt --error demo/writeLaunchArgs
fi
exec java "@$ARGS" "$@"
