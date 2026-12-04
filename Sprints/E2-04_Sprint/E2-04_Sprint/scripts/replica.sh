#!/usr/bin/env bash
# Uso: scripts/replica.sh <id> <quotaBytes> [token] [url]
# Todas as réplicas correm em exec/replicas (dados-<id>/ e eventos-<id>.txt).
# Falha só nesta réplica: TPF_OPTS="-Dtpf.falha=3" scripts/replica.sh B 4194304
set -euo pipefail
raiz="$(cd "$(dirname "$0")/.." && pwd)"
id="$1"; quota="$2"; token="${3:-}"; url="${4:-ws://localhost:8765}"
mkdir -p "$raiz/exec/replicas"
cd "$raiz/exec/replicas"
echo "PID $$ · réplica $id · quota $quota"
if [ -n "$token" ]; then
  JAVA_OPTS="${TPF_OPTS:-}" exec "$raiz/tpf-replica/build/install/tpf-replica/bin/tpf-replica" "$id" "$url" "$quota" "$token"
else
  JAVA_OPTS="${TPF_OPTS:-}" exec "$raiz/tpf-replica/build/install/tpf-replica/bin/tpf-replica" "$id" "$url" "$quota"
fi
