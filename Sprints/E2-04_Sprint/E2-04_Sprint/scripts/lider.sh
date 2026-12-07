#!/usr/bin/env bash
# Uso: scripts/lider.sh [pasta]   (por omissão exec/lider)
# Propriedades: TPF_OPTS="-Dtpf.falha=5 -Dtpf.alfa=2" scripts/lider.sh
# Requer DISCORD_TOKEN e DISCORD_GUILD_ID no ambiente.
set -euo pipefail
raiz="$(cd "$(dirname "$0")/.." && pwd)"
pasta="${1:-$raiz/exec/lider}"
mkdir -p "$pasta"
cd "$pasta"
echo "PID $$ · pasta $pasta"
JAVA_OPTS="${TPF_OPTS:-}" exec "$raiz/build/install/e2-04-sprint/bin/e2-04-sprint"
