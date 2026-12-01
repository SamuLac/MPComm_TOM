"""Gerenciador de grupo (mesmo papel do GroupMngr.py original).
Mudanças: guarda (ip, porta de dados, porta de controle, região) de cada peer,
usa mensagens enquadradas (netutil) e implementa 'unregister'/'reset'."""
from socket import *
from constMP import *
from netutil import send_obj, recv_obj

membership = []   # lista de dicts {ip, data, ctrl, region}


def serverLoop():
    serverSock = socket(AF_INET, SOCK_STREAM)
    serverSock.setsockopt(SOL_SOCKET, SO_REUSEADDR, 1)
    serverSock.bind(('0.0.0.0', GROUPMNGR_TCP_PORT))
    serverSock.listen(64)
    print('GroupMngr ouvindo na porta', GROUPMNGR_TCP_PORT)
    while True:
        conn, addr = serverSock.accept()
        req = recv_obj(conn)
        op = req.get('op') if req else None
        if op == 'register':
            entry = {k: req[k] for k in ('ip', 'data', 'ctrl', 'region')}
            membership[:] = [m for m in membership if (m['ip'], m['ctrl']) != (entry['ip'], entry['ctrl'])]
            membership.append(entry)
            print('Registrado:', entry, '| total =', len(membership))
            send_obj(conn, 'ok')
        elif op == 'list':
            send_obj(conn, list(membership))
        elif op == 'unregister':
            membership[:] = [m for m in membership if (m['ip'], m['ctrl']) != (req['ip'], req['ctrl'])]
            send_obj(conn, 'ok')
        elif op == 'reset':
            membership.clear()
            send_obj(conn, 'ok')
        elif op == 'stop':
            send_obj(conn, 'ok')
            conn.close()
            print('Parando.')
            break
        else:
            send_obj(conn, 'unknown op')
        conn.close()
    serverSock.close()


if __name__ == '__main__':
    serverLoop()
