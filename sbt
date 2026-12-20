#!/usr/bin/env bash
# Runs sbt without a system-wide install: fetches a pinned launcher once and checks its SHA-1.
set -euo pipefail
cd "$(dirname "$0")"
VERSION=1.13.2
SHA1=41219c37fb7cd6b7668165037d45ca5a0d23118e
JAR="project/.launcher/sbt-launch-$VERSION.jar"
if [[ ! -f "$JAR" ]]; then
  mkdir -p project/.launcher
  curl -fsSL -o "$JAR.tmp" "https://repo1.maven.org/maven2/org/scala-sbt/sbt-launch/$VERSION/sbt-launch-$VERSION.jar"
  echo "$SHA1  $JAR.tmp" | shasum -c - >/dev/null || { rm -f "$JAR.tmp"; echo "sbt launcher checksum mismatch" >&2; exit 1; }
  mv "$JAR.tmp" "$JAR"
fi
exec java -Xmx2g -Dfile.encoding=UTF-8 -jar "$JAR" "$@"
