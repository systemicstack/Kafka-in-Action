#!/usr/bin/env bash
set -euo pipefail
[[ "$#" == 0 ]]
cd -- "$(dirname -- "$0")"
exec docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 --describe --topic v2-orders-lanes
