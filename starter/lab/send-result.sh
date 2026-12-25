#!/usr/bin/env bash
set -euo pipefail
[[ "$#" == 2 && "$1" == '--case' ]]
exec "$(dirname -- "$0")/run-fixture.sh" result "$2"
