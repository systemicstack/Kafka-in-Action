#!/usr/bin/env bash
set -euo pipefail
here="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd -- "$here/.." && pwd)"
py="$root/.venv/bin/python"
if [[ ! -x "$py" ]]; then py=python3; fi
case "${1:-}:${2:-}" in
  13:test) dir="$here/streams/target"; exec java -cp "$dir/classes:$(cat "$dir/classpath.txt")" OrderEnrichment ;;
  13:live|14:leaders|14:metadata|14:majority|15:durability|16:keys|16:move) exec "$py" "$here/probe.py" "$2" ;;
  13:baseline|13:slowdown|13:skew|13:repair|13:retry|13:regression) exec "$py" "$here/backlog.py" "$2" ;;
  16:parallel) exec "$py" "$here/parallelism.py" ;;
  14:*|15:*|16:*) exec "$py" "$here/operations.py" "$1" "$2" ;;
  17:permissions) exec "$py" "$here/security_fixture.py" permissions ;;
  17:rotation) exec "$py" "$here/rotation.py" ;;
  17:*) exec "$py" "$here/security_checks.py" "$2" ;;
  *) printf '%s\n' 'Usage: run.sh 13 test|live, 14 leaders, 15 durability, 16 keys, or 17 permissions' >&2; exit 2 ;;
esac
