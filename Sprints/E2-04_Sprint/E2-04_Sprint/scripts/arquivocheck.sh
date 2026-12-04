#!/usr/bin/env bash
# Uso: scripts/arquivocheck.sh [falhas.txt] [--ref exec/lider-ref] [--r 3]
# Analisa exec/lider e todas as réplicas em exec/replicas.
set -euo pipefail
raiz="$(cd "$(dirname "$0")/.." && pwd)"
cp="$(ls "$raiz"/build/install/e2-04-sprint/lib/*.jar | tr '\n' ':')"
exec java -cp "$cp" tpf.ArquivoCheck "$raiz/exec/lider" "$raiz/exec/replicas" "$@"
