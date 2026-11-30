#!/bin/bash
# Start only StrategyRunner; exec preserves Ctrl-C/SIGTERM and its exit status.
set -euo pipefail
strategy_root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
strategy_build="$strategy_root/build/bin"
strategy_args=()
while [ "$#" -gt 0 ]; do
  case "$1" in
    --build-dir)
      [ "$#" -ge 2 ] || { echo 'Missing --build-dir value' >&2; exit 2; }
      strategy_build=$2
      shift 2
      ;;
    *)
      strategy_args+=("$1")
      shift
      ;;
  esac
done
if [ ! -x "$strategy_build/market_strategy" ]; then
  echo "Missing $strategy_build/market_strategy; run bash src/scripts/build.sh" >&2
  exit 1
fi
cd "$strategy_root"
exec "$strategy_build/market_strategy" "${strategy_args[@]}"
