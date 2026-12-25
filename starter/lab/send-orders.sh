#!/usr/bin/env bash
set -euo pipefail
[[ "$#" == 2 && "$1" == '--key-mode' ]]
exec "$(dirname -- "$0")/run-fixture.sh" orders "$2"
