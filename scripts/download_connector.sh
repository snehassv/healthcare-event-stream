#!/usr/bin/env bash
# Download the Snowflake Kafka connector (v4) and the encryption libraries it needs.
# The files go to connect/plugins/, which is in .gitignore.

set -euo pipefail

CONNECTOR_VERSION="4.5.0"
MAVEN="https://repo1.maven.org/maven2"

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DEST="$ROOT/connect/plugins/snowflake-kafka-connector"
mkdir -p "$DEST"

download() {
  local path="$1"
  local file
  file="$(basename "$path")"
  if [ -f "$DEST/$file" ]; then
    echo "already have $file"
  else
    echo "downloading $file"
    curl -fsSL -o "$DEST/$file" "$MAVEN/$path"
  fi
}

download "com/snowflake/snowflake-kafka-connector/${CONNECTOR_VERSION}/snowflake-kafka-connector-${CONNECTOR_VERSION}.jar"
# Snowflake's docs say the Maven JAR also needs these Bouncy Castle libraries (for the private key).
download "org/bouncycastle/bc-fips/2.1.0/bc-fips-2.1.0.jar"
download "org/bouncycastle/bcpkix-fips/2.1.8/bcpkix-fips-2.1.8.jar"

echo "Done:"
ls -lh "$DEST"
