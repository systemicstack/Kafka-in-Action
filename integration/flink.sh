#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
run(){ docker compose exec -T broker "/opt/kafka/bin/$1.sh" --bootstrap-server broker:9092 "${@:2}"; }
insert(){ run kafka-console-producer --topic "$1"; }
case "${1:-}" in
 submit)
   case "$2" in dock|freezer) ;; *) exit 2;; esac
   docker compose exec -T jobmanager /opt/flink/bin/sql-client.sh -j /opt/flink/usrlib/flink-sql-connector-kafka-5.1.0-2.2.jar -f "/lesson/$2.sql"
   ;;
 scans)
   insert dock-events <<'DATA'
{"scan_id":"DS-410","door_id":"D-4","door_state":"OPEN"}
{"scan_id":"DS-411","door_id":"D-1","door_state":"BLOCKED"}
{"scan_id":"DS-412","door_id":"D-7","door_state":"CLEAR"}
{"scan_id":"DS-413","door_id":"D-4","door_state":"BLOCKED"}
DATA
   ;;
 window)
   insert freezer-readings <<'DATA'
{"reading_id":"FR-51","observed_at":"2026-01-07 09:00:25","zone":"F3"}
{"reading_id":"FR-52","observed_at":"2026-01-07 09:04:50","zone":"F3"}
{"reading_id":"FR-53","observed_at":"2026-01-07 09:04:42","zone":"F3"}
DATA
   ;;
 advance)
   insert freezer-readings <<'DATA'
{"reading_id":"FR-54","observed_at":"2026-01-07 09:05:40","zone":"F3"}
DATA
   ;;
 stale)
   insert freezer-readings <<'DATA'
{"reading_id":"FR-55","observed_at":"2026-01-07 09:01:10","zone":"F3"}
{"reading_id":"FR-56","observed_at":"2026-01-07 09:10:50","zone":"F3"}
DATA
   ;;
 inspect) run kafka-console-consumer --topic "${2:?topic}" --from-beginning --max-messages "${3:?record count}" --timeout-ms 14000 ;;
 *) printf 'Use: %s submit dock|freezer, scans, window, advance, stale, or inspect TOPIC COUNT\n' "$0" >&2; exit 2 ;;
esac
