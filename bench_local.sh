#!/usr/bin/env bash
# Bateria de experimentos locais (WAN emulada) usada na análise de desempenho.
cd "$(dirname "$0")"; rm -f resultados_local.csv
LABEL=A_variaM_N6      ./run_local.sh "10,50,100,200" 3 6 4
LABEL=B_estresse_N6    SEND_MIN=0 SEND_MAX=0 ./run_local.sh "50,100,200" 3 6 4
for n in 3 6 9 12; do
  LABEL=C_variaN_N$n   ./run_local.sh "50" 2 $n $(( (2*n+2)/3 ))
done
LABEL=D_semWAN_N6      WAN_MS=0 JITTER_MS=0 ./run_local.sh "100" 3 6 4
