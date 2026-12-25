#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
default_target="$PWD/target"
if [[ -d target/dependency ]]; then default_target="$PWD/target"; fi
target="${KAFKA_M05_TARGET:-$default_target}"
sourcefile="$PWD/ResetOffsetDemo.java"
trial="$(date +%s)"
topic="reset-orders-$trial"
saved="existing-$trial"
fresh="fresh-$trial"
java_lab() { java -cp "$target/classes:$target/dependency/*" Lab "$@"; }
reset_consumer() { java --class-path "$target/dependency/*" "$sourcefile" "$topic" "$@"; }
echo '$ lab topic <new-topic>'
java_lab topic "$topic"
echo '$ lab seed <new-topic> 4 0 0'
java_lab seed "$topic" 4 0 0
echo '$ reset_consumer "$saved" 2 true 0   # read two and commit'
reset_consumer "$saved" 2 true 0
echo
echo '$ reset_consumer "$saved" 1 false 2  # same ID and earliest'
reset_consumer "$saved" 1 false 2
echo
echo '$ reset_consumer "$fresh" 1 false 0  # new ID, still earliest'
reset_consumer "$fresh" 1 false 0
echo
echo 'VERIFIED  Same topic, same earliest policy. Existing starts at 2. New starts at 0.'
