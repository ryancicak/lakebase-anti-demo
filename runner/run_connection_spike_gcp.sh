#!/bin/sh
# Round 5's runner on Google Cloud: run_connection_spike.sh's contract, through gcp_runner.py, which
# puts the harness's two AWS clients on Pub/Sub and Secret Manager and gives the competitor lane its
# pooled port and its TLS mode. run_connection_spike.sh is installed beside this, byte for byte,
# because it is one of the files the harness digests. `--watch` is the resident watcher the App
# drives through instance metadata and guest attributes (no SSH, no inbound port).
set -eu
umask 077

readonly RUNNER_ROOT=/opt/lakebase-anti-demo/round5
readonly PYTHON_BIN="${RUNNER_ROOT}/venv/bin/python3.12"
readonly RUNNER="${RUNNER_ROOT}/gcp_runner.py"

if [ "$#" -eq 5 ] && [ "$1" = "--resident-agent" ]; then
  exec "${PYTHON_BIN}" -I "${RUNNER}" "$@"
fi

if [ "$#" -ge 1 ] && [ "$1" = "--watch" ]; then
  exec "${PYTHON_BIN}" -I "${RUNNER}" "$@"
fi

if [ "$#" -ne 1 ]; then
  printf '%s\n' 'RUNNER_ERROR:request_missing'
  exit 64
fi

if [ "$(id -u)" -ne 0 ]; then
  printf '%s\n' 'RUNNER_ERROR:root_required'
  exit 77
fi

exec "${PYTHON_BIN}" -I "${RUNNER}" "$1"
