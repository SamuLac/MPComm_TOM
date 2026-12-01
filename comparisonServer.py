"""
Servidor de comparação (mesmo papel do comparisonServer.py original).

Correções em relação ao original:
  * compara TODAS as N*nMsgs posições do log (o original comparava só nMsgs-1);
  * compara TODOS os peers (o original usava range(1, N-1) e pulava o último);
  * lê o log com enquadramento (o original fazia um único recv(32768), que trunca logs grandes);
  * passa o modo (ordered/unordered) aos peers e coleta estatísticas de tempo.

Uso interativo (como o original):   python3 comparisonServer.py
Uso em lote (benchmark):            python3 comparisonServer.py --batch 10,50,100 --modes unordered,ordered --reps 3
"""
import argparse, csv, os, sys, time, statistics
from socket import *
from constMP import *
from netutil import send_obj, recv_obj, request

ap = argparse.ArgumentParser()
ap.add_argument('--batch', help='lista de nMsgs separada por vírgula (modo não interativo)')
ap.add_argument('--modes', default='unordered,ordered')
ap.add_argument('--reps', type=int, default=1)
ap.add_argument('--stop', action='store_true', help='no modo lote, encerra peers e GroupMngr ao final')
ap.add_argument('--send-min', type=float, default=SEND_MIN_MS)
ap.add_argument('--send-max', type=float, default=SEND_MAX_MS)
ap.add_argument('--csv', default='resultados.csv')
ap.add_argument('--label', default='', help='rótulo do cenário, gravado no CSV')
ap.add_argument('--show', type=int, default=12, help='mostra as K primeiras entregas de cada peer (0 = não mostra)')
args = ap.parse_args()

serverSock = socket(AF_INET, SOCK_STREAM)
serverSock.setsockopt(SOL_SOCKET, SO_REUSEADDR, 1)
serverSock.bind(('0.0.0.0', SERVER_PORT))
serverSock.listen(64)


def getPeers():
    peers = request((GROUPMNGR_ADDR, GROUPMNGR_TCP_PORT), {'op': 'list'})
    # ordem estável: o índice na lista é o ID do processo
    return peers


def startPeers(peers, nMsgs, mode, rep=0):
    for i, p in enumerate(peers):
        cfg = {'id': i, 'nMsgs': nMsgs, 'mode': mode, 'peers': peers, 'seed': 1000 * rep + i,
               'send_min': args.send_min, 'send_max': args.send_max}
        print('  ', request((p['ip'], p['ctrl']), cfg))


def waitForLogsAndCompare(nPeers, nMsgs):
    logs, stats = {}, {}
    while len(logs) < nPeers:
        conn, addr = serverSock.accept()
        rep = recv_obj(conn)
        conn.close()
        logs[rep['id']] = rep['log']
        stats[rep['id']] = rep['stats']
        print('  log recebido do peer %d (%d mensagens, %.2fs)' % (rep['id'], len(rep['log']), rep['stats']['elapsed_s']))

    if args.show:
        K = min(args.show, nPeers * nMsgs)
        print('  Primeiras %d entregas em cada peer (remetente:nº da mensagem):' % K)
        for i in sorted(logs):
            print('    peer %-2d: %s' % (i, ' '.join('%d:%-3d' % m for m in logs[i][:K])))

    total = nPeers * nMsgs
    for i, l in logs.items():
        if len(l) != total:
            print('  ATENÇÃO: peer %d entregou %d de %d mensagens' % (i, len(l), total))
    ref = logs[0]
    unordered = 0
    for j in range(total):
        if any(j >= len(logs[i]) or logs[i][j] != ref[j] for i in range(1, nPeers)):
            unordered += 1
    return unordered, total, stats


def runRound(nMsgs, mode, rep=0):
    peers = getPeers()
    if len(peers) < N:
        print('Só %d peers registrados (N=%d).' % (len(peers), N))
    peers = peers[:N]
    print('\n=== nMsgs=%d  modo=%s  rep=%d  peers=%s' % (nMsgs, mode, rep, [(p['ip'], p['region']) for p in peers]))
    startPeers(peers, nMsgs, mode, rep)
    unordered, total, stats = waitForLogsAndCompare(len(peers), nMsgs)
    el = [s['elapsed_s'] for s in stats.values()]
    row = {
        'label': args.label, 'mode': mode, 'N': len(peers), 'nMsgs': nMsgs, 'rep': rep,
        'total_delivered_per_peer': total, 'unordered_rounds': unordered,
        'elapsed_max_s': max(el), 'elapsed_mean_s': statistics.mean(el),
        # tempo global (relógios de parede; na AWS sincronizados via NTP/Amazon Time Sync)
        'global_s': max(s['t_done'] for s in stats.values()) - min(s['t_start'] for s in stats.values()),
        'tail_after_last_send_s': max(s['t_done'] for s in stats.values()) - max(s['t_last_send'] for s in stats.values()),
        'start_skew_s': max(s['t_start'] for s in stats.values()) - min(s['t_start'] for s in stats.values()),
        'send_phase_max_s': max(s['send_phase_s'] for s in stats.values()),
        'lat_mean_ms': statistics.mean(s['lat_mean_ms'] for s in stats.values()),
        'lat_p95_ms': max(s['lat_p95_ms'] for s in stats.values()),
        'msgs_data': sum(s['sent_data'] for s in stats.values()),
        'msgs_ack': sum(s['sent_ack'] for s in stats.values()),
        'bytes': sum(s['bytes_sent'] for s in stats.values()),
    }
    print('  >> %d de %d posições com ordem divergente entre os peers' % (unordered, total))
    print('  >> tempo (máx entre peers) = %.2fs | latência média = %.1f ms | p95 = %.1f ms | msgs: %d DATA + %d ACK'
          % (row['elapsed_max_s'], row['lat_mean_ms'], row['lat_p95_ms'], row['msgs_data'], row['msgs_ack']))
    new = not os.path.exists(args.csv)
    with open(args.csv, 'a', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(row))
        if new:
            w.writeheader()
        w.writerow(row)
    return row


def stopAll():
    for i, p in enumerate(getPeers()):
        try:
            request((p['ip'], p['ctrl']), {'id': i, 'nMsgs': 0, 'mode': 'x', 'peers': [], 'send_min': 0, 'send_max': 0})
        except OSError:
            pass
    request((GROUPMNGR_ADDR, GROUPMNGR_TCP_PORT), {'op': 'stop'})


def main():
    if args.batch:
        for n in [int(x) for x in args.batch.split(',')]:
            for r in range(args.reps):
                for mode in args.modes.split(','):
                    runRound(n, mode, r)
        if args.stop:
            stopAll()
        return
    while True:
        n = int(input('\nNúmero de mensagens por peer (0 para encerrar) => '))
        if n == 0:
            stopAll()
            break
        m = input('Modo [o]rdered / [u]nordered => ').strip().lower()
        runRound(n, 'unordered' if m.startswith('u') else 'ordered')


if __name__ == '__main__':
    main()
