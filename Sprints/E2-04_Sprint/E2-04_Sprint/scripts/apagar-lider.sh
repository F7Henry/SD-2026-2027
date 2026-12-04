#!/usr/bin/env bash
# Simula a perda do disco do líder: guarda uma cópia de referência para o
# ArquivoCheck (exec/lider-ref) e apaga tudo exceto master.key e replicas.txt.
set -euo pipefail
raiz="$(cd "$(dirname "$0")/.." && pwd)"
lider="$raiz/exec/lider"
rm -rf "$raiz/exec/lider-ref"
cp -r "$lider" "$raiz/exec/lider-ref"
find "$lider" -mindepth 1 -maxdepth 1 ! -name master.key ! -name replicas.txt -exec rm -rf {} +
echo "Ficou: $(ls "$lider")  ·  referência em exec/lider-ref"
