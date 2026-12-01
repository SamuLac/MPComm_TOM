"""
MPComm + multicast totalmente ordenado (relógios de Lamport).

Algoritmo extraído da Nota 5.3 / Fig. 5.10 de Van Steen & Tanenbaum (DS4), aplicado
ao MPComm: em vez de ENTER/ACK/RELEASE para uma seção crítica, cada mensagem de
aplicação (DATA) é multicast com carimbo de tempo de Lamport e só é ENTREGUE à
aplicação quando:
   (1) está na cabeça da fila local (ordenada por (timestamp, id do remetente)); e
   (2) foi confirmada (ACK) por TODOS os processos do grupo.

Correspondência com a Fig. 5.10:
   requestToEnter -> multicastData   (incrementa relógio, põe na própria fila, envia a todos)
   ackToEnter     -> ackData         (incrementa relógio, envia ACK -- aqui a TODOS, como no
                                       texto da Seção 5.2: "the receiver multicasts an ack")
   receive        -> onReceive       (relógio = max(local, msg)+1; enfileira; confirma)
   allowedToEnter -> canDeliver      (cabeça da fila + confirmada por todos)
   release        -> deliver         (retira da fila e descarta os ACKs associados)

Premissas do algoritmo: canais confiáveis e FIFO. Por isso o transporte passou de UDP
(original) para TCP: uma conexão TCP por par de peers garante as duas coisas.

Modo 'unordered': mesmo transporte, sem ACKs e sem fila -- entrega na chegada.
É a linha de base para medir o custo da ordenação (parte 4).

Uso (AWS):   python3 peerCommunicatorTOM.py
Uso (local): python3 peerCommunicatorTOM.py --ip 127.0.0.1 --data-port 7001 --ctrl-port 8001 \
                 --region A --emulate-wan
"""
import argparse, threading, queue, random, time, heapq, statistics, os, sys
from socket import *
from constMP import *
from netutil import send_obj, recv_obj, request

# ------------------------------------------------------------------ argumentos
ap = argparse.ArgumentParser()
ap.add_argument('--ip', help='IP a registrar (padrão: IP público via ipify)')
ap.add_argument('--data-port', type=int, default=PEER_DATA_PORT)
ap.add_argument('--ctrl-port', type=int, default=PEER_TCP_PORT)
ap.add_argument('--region', default=os.environ.get('REGION', 'A'), help='rótulo da região (só informativo/emulação)')
ap.add_argument('--emulate-wan', action='store_true',
                help='atraso artificial entre regiões diferentes (testes locais)')
ap.add_argument('--wan-ms', type=float, default=80.0, help='atraso médio entre regiões (ms)')
ap.add_argument('--jitter-ms', type=float, default=60.0, help='variação aleatória (ms)')
ap.add_argument('--quiet', action='store_true')
args = ap.parse_args()


def say(*a):
    if not args.quiet:
        print(*a, flush=True)


def get_public_ip():
    from requests import get
    return get('https://api.ipify.org', timeout=10).content.decode('utf8')


# ------------------------------------------------------------- canal de saída
class Link:
    """Conexão TCP de saída para um peer. Com --emulate-wan, cada mensagem é
    retida por um atraso aleatório, mas a ordem FIFO do enlace é preservada."""

    def __init__(self, sock, delay_fn):
        self.sock, self.delay_fn = sock, delay_fn
        self.q = queue.Queue()
        self.bytes = 0
        self.last_due = 0.0
        self.t = threading.Thread(target=self._run, daemon=True)
        self.t.start()

    def send(self, obj):
        d = self.delay_fn()
        due = max(self.last_due, time.time() + d)      # nunca ultrapassa a anterior -> FIFO
        self.last_due = due
        self.q.put((due, obj))

    def _run(self):
        while True:
            due, obj = self.q.get()
            if obj is None:
                break
            wait = due - time.time()
            if wait > 0:
                time.sleep(wait)
            self.bytes += send_obj(self.sock, obj)

    def close(self):
        self.q.put((0, None))
        self.t.join()
        try:
            self.sock.shutdown(SHUT_WR)
        except OSError:
            pass


# ------------------------------------------------------------------ o peer
class Peer:
    def __init__(self, me, n_msgs, peers, mode, send_min, send_max, seed=None):
        self.seed = seed
        self.me, self.nMsgs, self.peers, self.mode = me, n_msgs, peers, mode
        self.N = len(peers)
        self.others = [j for j in range(self.N) if j != me]
        self.send_min, self.send_max = send_min, send_max
        self.lock = threading.Lock()
        self.inbox = queue.Queue()
        # --- estado do algoritmo (Fig. 5.10)
        self.clock = 0
        self.queue = []                  # heap de (ts, sender, msgNumber, sendWallTime)
        self.acks = {}                   # (ts, sender) -> conjunto de quem confirmou
        # --- estatísticas
        self.log = []                    # ordem de ENTREGA: (sender, msgNumber)
        self.latencies = []              # tempo de parede envio -> entrega, msgs remotas (s)
        self.sent = {'DATA': 0, 'ACK': 0}
        self.ends = 0
        self.done = threading.Event()

    # ............................................................ malha TCP
    def connect_mesh(self, listen_sock):
        my_region = self.peers[self.me]['region']

        def delay_for(j):
            if not args.emulate_wan or self.peers[j]['region'] == my_region:
                return lambda: 0.0
            return lambda: max(0.0, random.uniform(args.wan_ms - args.jitter_ms,
                                                   args.wan_ms + args.jitter_ms)) / 1000.0

        inbound = {}

        def acceptor():
            while len(inbound) < len(self.others):
                c, _ = listen_sock.accept()
                hello = recv_obj(c)
                inbound[hello[1]] = c

        ta = threading.Thread(target=acceptor)
        ta.start()
        self.links = {}
        for j in self.others:
            p = self.peers[j]
            s = socket(AF_INET, SOCK_STREAM)
            s.setsockopt(IPPROTO_TCP, TCP_NODELAY, 1)
            for attempt in range(100):
                try:
                    s.connect((p['ip'], p['data']))
                    break
                except OSError:
                    time.sleep(0.1)
            send_obj(s, ('HELLO', self.me))
            self.links[j] = Link(s, delay_for(j))
        ta.join()
        self.readers = []
        for j, c in inbound.items():
            t = threading.Thread(target=self._reader, args=(j, c), daemon=True)
            t.start()
            self.readers.append(t)
        say('Malha TCP pronta: %d enlaces de saída, %d de entrada' % (len(self.links), len(inbound)))

    def _reader(self, j, c):
        while True:
            obj = recv_obj(c)
            if obj is None:
                break
            self.inbox.put(obj)
        c.close()

    def multicast(self, obj):
        for j in self.others:
            self.links[j].send(obj)

    # ................................................ algoritmo (Fig. 5.10 adaptada)
    def multicastData(self, k):                      # ~ requestToEnter
        with self.lock:
            now = time.time()
            if self.mode == 'unordered':
                self.multicast(('DATA', 0, self.me, k, now))
                self._deliver(self.me, k, now)       # entrega local imediata
            else:
                self.clock += 1
                ts = self.clock
                heapq.heappush(self.queue, (ts, self.me, k, now))
                self.acks.setdefault((ts, self.me), set()).add(self.me)  # o remetente "confirma" a si mesmo
                self.multicast(('DATA', ts, self.me, k, now))
                self._tryDeliver()
            self.sent['DATA'] += len(self.others)
            self._checkDone()

    def ackData(self, ts, sender):                   # ~ ackToEnter
        self.clock += 1
        self.multicast(('ACK', self.clock, self.me, ts, sender))
        self.sent['ACK'] += len(self.others)

    def onReceive(self, msg):                        # ~ receive
        kind = msg[0]
        if kind == 'END':
            self.ends += 1
        elif self.mode == 'unordered':
            _, _, sender, k, sendt = msg
            self._deliver(sender, k, sendt)
        elif kind == 'DATA':
            _, ts, sender, k, sendt = msg
            self.clock = max(self.clock, ts) + 1     # regra de Lamport
            heapq.heappush(self.queue, (ts, sender, k, sendt))
            a = self.acks.setdefault((ts, sender), set())
            a.add(sender)                            # o envio vale como confirmação do remetente
            a.add(self.me)                           # e eu mesmo confirmo...
            self.ackData(ts, sender)                 # ...multicast do ACK
        elif kind == 'ACK':
            _, ackts, acker, ts, sender = msg
            self.clock = max(self.clock, ackts) + 1
            # um ACK pode chegar ANTES da própria mensagem (vindo de um terceiro): guarda mesmo assim
            self.acks.setdefault((ts, sender), set()).add(acker)
        self._tryDeliver()
        self._checkDone()

    def canDeliver(self):                            # ~ allowedToEnter
        if not self.queue:
            return False
        ts, sender, _, _ = self.queue[0]
        return len(self.acks.get((ts, sender), ())) == self.N

    def _tryDeliver(self):
        while self.mode == 'ordered' and self.canDeliver():   # ~ release
            ts, sender, k, sendt = heapq.heappop(self.queue)
            del self.acks[(ts, sender)]
            self._deliver(sender, k, sendt)

    def _deliver(self, sender, k, sendt):
        if sender != self.me:                        # latência só de mensagens remotas
            self.latencies.append(time.time() - sendt)
        self.log.append((sender, k))
        say('Entregue: mensagem %d do processo %d' % (k, sender))

    def _checkDone(self):
        if not self.done.is_set() and self.ends == len(self.others) and len(self.log) == self.N * self.nMsgs:
            self.t_done = time.time()                # instante exato da última entrega
            self.done.set()

    # ............................................................ execução
    def run(self, listen_sock):
        self.connect_mesh(listen_sock)
        t_start = time.time()

        # mesma semente nos dois modos -> mesmo cronograma de envios (comparação pareada)
        rnd = random.Random(self.seed)

        def sender():
            for k in range(self.nMsgs):
                time.sleep(rnd.uniform(self.send_min, self.send_max) / 1000.0)
                self.multicastData(k)
            with self.lock:
                self.multicast(('END', self.me))     # FIFO: chega depois de todos os DATA
            self.t_last_send = time.time()

        ts_ = threading.Thread(target=sender)
        ts_.start()
        while not self.done.is_set():
            try:
                msg = self.inbox.get(timeout=0.5)
            except queue.Empty:
                with self.lock:
                    self._checkDone()
                continue
            with self.lock:
                self.onReceive(msg)
        t_done = self.t_done
        ts_.join()
        for l in self.links.values():
            l.close()
        lat = sorted(self.latencies)
        stats = {
            'mode': self.mode, 'N': self.N, 'nMsgs': self.nMsgs,
            'elapsed_s': t_done - t_start,
            'send_phase_s': self.t_last_send - t_start,
            't_start': t_start, 't_last_send': self.t_last_send, 't_done': t_done,
            'lat_mean_ms': 1000 * statistics.mean(lat),
            'lat_p50_ms': 1000 * lat[len(lat) // 2],
            'lat_p95_ms': 1000 * lat[int(0.95 * (len(lat) - 1))],
            'lat_max_ms': 1000 * lat[-1],
            'sent_data': self.sent['DATA'], 'sent_ack': self.sent['ACK'],
            'bytes_sent': sum(l.bytes for l in self.links.values()),
            'region': self.peers[self.me]['region'],
        }
        for t in self.readers:
            t.join(timeout=5)
        return self.log, stats


# ------------------------------------------------------------------ main
def main():
    myip = args.ip or get_public_ip()
    say('Meu IP:', myip, '| região:', args.region)

    dataSock = socket(AF_INET, SOCK_STREAM)
    dataSock.setsockopt(SOL_SOCKET, SO_REUSEADDR, 1)
    dataSock.bind(('0.0.0.0', args.data_port))
    dataSock.listen(64)
    ctrlSock = socket(AF_INET, SOCK_STREAM)
    ctrlSock.setsockopt(SOL_SOCKET, SO_REUSEADDR, 1)
    ctrlSock.bind(('0.0.0.0', args.ctrl_port))
    ctrlSock.listen(4)

    request((GROUPMNGR_ADDR, GROUPMNGR_TCP_PORT),
            {'op': 'register', 'ip': myip, 'data': args.data_port, 'ctrl': args.ctrl_port,
             'region': args.region})
    say('Registrado no GroupMngr', (GROUPMNGR_ADDR, GROUPMNGR_TCP_PORT))

    while True:
        say('Aguardando sinal de início...')
        conn, _ = ctrlSock.accept()
        cfg = recv_obj(conn)                       # {'id', 'nMsgs', 'mode', 'peers', 'send_min', 'send_max'}
        send_obj(conn, 'Peer %d iniciado (%s)' % (cfg['id'], cfg['mode']))
        conn.close()
        if cfg['nMsgs'] == 0:
            say('Encerrando.')
            return
        say('Sou o processo %d; modo=%s; %d mensagens' % (cfg['id'], cfg['mode'], cfg['nMsgs']))
        peer = Peer(cfg['id'], cfg['nMsgs'], cfg['peers'], cfg['mode'], cfg['send_min'], cfg['send_max'],
                    cfg.get('seed'))
        log, stats = peer.run(dataSock)
        with open('logfile%d.log' % cfg['id'], 'w') as f:
            f.write(str(log))
        say('Concluído em %.2fs; enviando log ao servidor de comparação' % stats['elapsed_s'])
        request((SERVER_ADDR, SERVER_PORT), {'id': cfg['id'], 'log': log, 'stats': stats}, expect_reply=False)


if __name__ == '__main__':
    main()
