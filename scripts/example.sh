#!/usr/bin/env bash
# Start one disposable cluster, modify a key conditionally, read it and exit.
set -euo pipefail
cd "$(dirname "$0")/.."
test -x bin/tmctl && test -x bin/tidemarkd || { echo "Run make build first" >&2; exit 1; }
python3 - <<'PY'
import socket
ports=[]
for port in range(26830,26833):
    s=socket.socket()
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind(('127.0.0.1',port))
    s.listen()
    ports.append(s)
PY
base=$(mktemp -d "${TM_DATA:-${TMPDIR:-/tmp}}/tidemark-example.XXXXXXXX")
pids=()
finish() {
    rc=$?
    for pid in "${pids[@]}"; do kill -TERM "$pid" 2>/dev/null || true; done
    for pid in "${pids[@]}"; do wait "$pid" || true; done
    if ((rc)); then tail -n 12 "$base"/*.log >&2 || true; fi
    rm -rf -- "$base"
}
trap finish EXIT
trap 'exit 130' INT TERM
peers=1=127.0.0.1:26830,2=127.0.0.1:26831,3=127.0.0.1:26832
for id in 1 2 3; do
    bin/tidemarkd --id "$id" --peers "$peers" --data "$base/$id" >"$base/$id.log" 2>&1 &
    pids+=("$!")
done
endpoints=127.0.0.1:26830,127.0.0.1:26831,127.0.0.1:26832
for pid in "${pids[@]}"; do kill -0 "$pid"; done
bin/tmctl --endpoints "$endpoints" put demo one
# Protobuf JSON encodes bytes in base64. ZGVtbw== denotes "demo" and dHdv denotes "two".
bin/tmctl --endpoints "$endpoints" txn - <<'JSON'
{
  "compare": [{"key":"ZGVtbw==","target":"VERSION","result":"EQUAL","revision":"1"}],
  "success": [{"put":{"key":"ZGVtbw==","value":"dHdv"}}],
  "failure": [{"range":{"key":"ZGVtbw=="}}]
}
JSON
bin/tmctl --endpoints "$endpoints" get demo
