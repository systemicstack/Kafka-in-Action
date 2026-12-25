#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
echo '$ docker version --format "{{.Server.Version}}"'
docker version --format '{{.Server.Version}}'
echo '$ docker pull apache/kafka:4.2.0'
docker pull apache/kafka:4.2.0
echo '$ docker compose up -d'
docker compose up -d
echo '$ docker compose ps'
docker compose ps
echo '$ mvn -q package dependency:copy-dependencies'
mvn -q package dependency:copy-dependencies
lab() { java -cp 'target/classes:target/dependency/*' Lab "$@"; }
for n in 1 2 3 4 5; do
  if ready=$(lab ready unused 2>/dev/null); then break; fi
  sleep 1
done
test -n "$ready"
echo "$ready"
topic="setup-orders-$(date +%s)"
echo '$ lab topic '"$topic"
lab topic "$topic"
echo '$ lab seed '"$topic"' 1 0'
lab seed "$topic" 1 0
echo '$ docker compose exec -T kafka kafka-console-consumer (3 records)'
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic "$topic" --from-beginning --max-messages 3 --timeout-ms 12000 --formatter-property print.partition=true --formatter-property print.offset=true --formatter-property print.key=true
