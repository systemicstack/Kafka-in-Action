#!/usr/bin/env bash
set -euo pipefail
[[ "$#" == 6 && "$1" == '--partition' && "$3" == '--offset' && "$5" == '--count' ]]
cd -- "$(dirname -- "$0")"
args=(--partition "$2" --offset "$4" --max-messages "$6")
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic v2-orders-lanes "${args[@]}" --timeout-ms 12000 \
  --formatter-property print.partition=true --formatter-property print.offset=true \
  --formatter-property print.key=true
