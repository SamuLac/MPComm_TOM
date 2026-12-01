#!/usr/bin/env bash
# Experimento completo numa única máquina, emulando duas "regiões" (A e B).
# Uso: ./run_local.sh "10,50,100" 3 [N] [nA]       -> nMsgs, repetições, nº de peers, quantos na região A
#      WAN_MS / JITTER_MS ajustam a latência emulada entre regiões.
set -e
cd "$(dirname "$0")"
BATCH=${1:-"10,50"}; REPS=${2:-1}; export N_PEERS=${3:-6}; NA=${4:-4}
WAN_MS=${WAN_MS:-80}; JITTER_MS=${JITTER_MS:-60}; LABEL=${LABEL:-local-emulado}
export SERVER_ADDR=127.0.0.1 GROUPMNGR_ADDR=127.0.0.1
mkdir -p logs_local
python3 GroupMngr.py > logs_local/groupmngr.out 2>&1 &
sleep 0.5
for i in $(seq 0 $((N_PEERS-1))); do
  R=A; [ "$i" -ge "$NA" ] && R=B
  python3 peerCommunicatorTOM.py --ip 127.0.0.1 --data-port $((7000+i)) --ctrl-port $((8000+i)) \
     --region $R --emulate-wan --wan-ms "$WAN_MS" --jitter-ms "$JITTER_MS" --quiet \
     > logs_local/peer$i.out 2>&1 &
done
sleep 1
python3 comparisonServer.py --stop --send-min "${SEND_MIN:-10}" --send-max "${SEND_MAX:-100}" --batch "$BATCH" --reps "$REPS" --label "$LABEL" --csv "${CSV:-resultados_local.csv}"
wait
