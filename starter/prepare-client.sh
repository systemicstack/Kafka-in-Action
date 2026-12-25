#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
mkdir -p .cache/lib
from="$(docker compose -f lab/compose.yaml ps -q kafka)"
for jar in kafka-clients-4.2.0.jar slf4j-api-1.7.36.jar log4j-api-2.25.3.jar log4j-core-2.25.3.jar log4j-slf4j-impl-2.25.3.jar; do
  docker cp "$from:/opt/kafka/libs/$jar" .cache/lib/
done
javac -cp '.cache/lib/*' -d .cache lab/Fixture.java
