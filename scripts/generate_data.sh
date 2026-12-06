#!/usr/bin/env bash
# Make fake (synthetic) patient data with Synthea.
#
# Synthea is a Java program. To avoid installing Java on your Mac,
# we run it inside a small Java container.
#
# Usage:  ./scripts/generate_data.sh            (1000 patients)
#         ./scripts/generate_data.sh 200        (smaller, faster)
#
# Output: data/synthea/csv/*.csv  (the data/ folder is in .gitignore, so it never goes to GitHub)

set -euo pipefail

POPULATION="${1:-1000}"
SYNTHEA_VERSION="v4.0.0"      # pinned, so everyone gets the same program
SEED=42                       # same seed + same end date = same row counts every run
END_DATE=20261201             # the simulation stops on this date (YYYYMMDD)

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DATA="$ROOT/data"
JAR="$DATA/bin/synthea-${SYNTHEA_VERSION}.jar"

mkdir -p "$DATA/bin"

if [ ! -f "$JAR" ]; then
  echo "Downloading Synthea ${SYNTHEA_VERSION} (about 200 MB, only the first time)..."
  curl -fL -o "$JAR" \
    "https://github.com/synthetichealth/synthea/releases/download/${SYNTHEA_VERSION}/synthea-with-dependencies.jar"
fi

# Start clean, so old files don't mix with new ones.
rm -rf "$DATA/synthea"

echo "Generating ${POPULATION} patients (takes 1-3 minutes)..."
docker run --rm \
  -v "$DATA:/data" -w /data \
  eclipse-temurin:21-jre \
  java -jar "bin/synthea-${SYNTHEA_VERSION}.jar" \
    -p "$POPULATION" -s "$SEED" -cs "$SEED" \
    -r "$END_DATE" -e "$END_DATE" \
    --exporter.csv.export=true \
    --exporter.fhir.export=false \
    --exporter.hospital.fhir.export=false \
    --exporter.practitioner.fhir.export=false \
    --exporter.baseDirectory=/data/synthea \
    Massachusetts > "$DATA/synthea_run.log" 2>&1

echo "Done. Row counts (including the header line):"
wc -l "$DATA/synthea/csv/patients.csv" \
      "$DATA/synthea/csv/encounters.csv" \
      "$DATA/synthea/csv/providers.csv" \
      "$DATA/synthea/csv/organizations.csv"
