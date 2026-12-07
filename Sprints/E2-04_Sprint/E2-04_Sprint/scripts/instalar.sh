#!/usr/bin/env bash
# Compila e instala o líder e a réplica em build/install (scripts com "exec java").
# Assim o PID de cada processo é o da JVM e kill -9 / -STOP / -CONT atingem-na.
set -euo pipefail
cd "$(dirname "$0")/.."
./gradlew -q installDist :tpf-replica:installDist
echo "Líder:   build/install/e2-04-sprint/bin/e2-04-sprint"
echo "Réplica: tpf-replica/build/install/tpf-replica/bin/tpf-replica"
