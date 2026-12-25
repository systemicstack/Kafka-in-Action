#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
run(){ docker compose exec -T broker "/opt/kafka/bin/$1.sh" --bootstrap-server broker:9092 "${@:2}"; }
topic=depot-scans
group=depot-dispatch
case "${1:-}" in
 seed)
   printf 'north:{"scan":"DX-143","lane":"N","event":"accepted"}\nwest:{"scan":"DX-144","lane":"W","event":"accepted"}\n' |
     run kafka-console-producer --topic "$topic" --property parse.key=true --property key.separator=:
   ;;
 burst)
   printf 'west:{"scan":"DX-203","lane":"W","event":"accepted"}\nwest:{"scan":"DX-204","lane":"W","event":"accepted"}\nwest:{"scan":"DX-205","lane":"W","event":"accepted"}\n' |
     run kafka-console-producer --topic "$topic" --property parse.key=true --property key.separator=:
   ;;
 read)
   run kafka-console-consumer --topic "$topic" --group "$group" --from-beginning --max-messages "${2:?record count}" --timeout-ms 12000 --consumer-property auto.commit.interval.ms=100        --formatter-property print.partition=true --formatter-property print.offset=true
   ;;
 offsets) run kafka-consumer-groups --describe --group "$group" ;;
 broker) run kafka-topics --describe --topic "$topic" ;;
 *) printf 'Use: %s seed|burst|read N|offsets|broker\n' "$0" >&2; exit 2 ;;
esac
