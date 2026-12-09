#!/usr/bin/env bash
# export-openapi.sh <jar-path> <ui-dir>
# Boots the server on an ephemeral port, fetches /v3/api-docs, writes
# <ui-dir>/openapi.json — the committed generator input for the typed UI client.
set -euo pipefail

JAR="${1:?jar path required}"
UI_DIR="${2:?ui dir required}"
PORT=18099
OUT="${UI_DIR}/openapi.json"

JAVA_BIN="${JAVA_HOME:+$JAVA_HOME/bin/java}"
JAVA_BIN="${JAVA_BIN:-java}"
PYTHON="${PYTHON:-$(command -v python3 || command -v python || echo python)}"

"${JAVA_BIN}" -jar "${JAR}" --server.port="${PORT}" --spring.main.banner-mode=off \
    >/tmp/clusterpilot-export.log 2>&1 &
SERVER_PID=$!
trap 'kill ${SERVER_PID} 2>/dev/null || true' EXIT

for _ in $(seq 1 60); do
    curl -sf "http://localhost:${PORT}/api/health" >/dev/null 2>&1 && break
    sleep 1
done

curl -sf "http://localhost:${PORT}/v3/api-docs" -o "${OUT}"

"${PYTHON}" - "${OUT}" <<'PY'
import json, sys
doc = json.load(open(sys.argv[1]))
assert doc["openapi"].startswith("3.1"), f"not 3.1: {doc['openapi']}"
assert len(doc["paths"]) > 0, "no paths"
print(f"openapi.json: {doc['openapi']} — {len(doc['paths'])} paths")
PY
