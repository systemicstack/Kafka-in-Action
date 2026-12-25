#!/usr/bin/env bash
# One fresh topic per run. Checks one write and two independent reads.
set -euo pipefail
here="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
d=(docker compose -f "$here/compose.yaml")
topic="v2-orders-smoke-$(date +%s)-$$"
cli() {
  local tool="$1"
  shift
  "${d[@]}" exec -T kafka "/opt/kafka/bin/$tool.sh" --bootstrap-server kafka:29092 "$@"
}
echo "Create a fresh orders topic: $topic"
cli kafka-topics --create --topic "$topic" --partitions 1 --replication-factor 1
cli kafka-topics --describe --topic "$topic"
echo "Publish one event: A104 | OrderPlaced"
printf '%s\n' 'A104|OrderPlaced' |
  cli kafka-console-producer --topic "$topic" --sync \
    --reader-property parse.key=true --reader-property 'key.separator=|'
read_once() {
  cli kafka-console-consumer --topic "$topic" --group "$topic-$1" \
    --from-beginning --max-messages 1 --timeout-ms 12000 \
    --formatter-property print.partition=true --formatter-property print.offset=true \
    --formatter-property print.key=true
}
inventory="$(read_once inventory)"
billing="$(read_once billing)"
printf 'Inventory: %s\nBilling:   %s\n' "$inventory" "$billing"
expected=$'Partition:0\tOffset:0\tA104\tOrderPlaced'
[[ "$inventory" == "$expected" && "$billing" == "$expected" ]]
echo 'PASS: Both fresh groups read the same order at the same position.'
