#!/bin/sh
set -eu
VERSION="${JMX_EXPORTER_VERSION:-1.0.1}"
DIR="$(cd "$(dirname "$0")/.." && pwd)/jmx"
JAR="$DIR/jmx_prometheus_javaagent.jar"
URL="https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/${VERSION}/jmx_prometheus_javaagent-${VERSION}.jar"

mkdir -p "$DIR"
echo "downloading $URL"
curl -fsSL -o "$JAR.tmp" "$URL"
EXPECTED="$(curl -fsSL "$URL.sha1" | awk '{print $1}')"
if command -v shasum >/dev/null 2>&1; then
  ACTUAL="$(shasum -a 1 "$JAR.tmp" | awk '{print $1}')"
else
  ACTUAL="$(sha1sum "$JAR.tmp" | awk '{print $1}')"
fi
if [ "$EXPECTED" != "$ACTUAL" ]; then
  echo "SHA-1 mismatch: expected $EXPECTED, got $ACTUAL" >&2
  rm -f "$JAR.tmp"
  exit 1
fi
mv "$JAR.tmp" "$JAR"
chmod 644 "$JAR"
echo "ok: $JAR (version $VERSION, sha1 $ACTUAL)"
