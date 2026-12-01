"""Enquadramento de mensagens sobre TCP: [4 bytes de tamanho][pickle]."""
import pickle, struct

_HDR = struct.Struct('!I')


def send_obj(sock, obj):
    data = pickle.dumps(obj)
    sock.sendall(_HDR.pack(len(data)) + data)
    return _HDR.size + len(data)


def _recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            return None
        buf += chunk
    return bytes(buf)


def recv_obj(sock):
    hdr = _recv_exact(sock, _HDR.size)
    if hdr is None:
        return None
    (n,) = _HDR.unpack(hdr)
    data = _recv_exact(sock, n)
    return None if data is None else pickle.loads(data)


def request(addr, obj, expect_reply=True):
    """Abre conexão, envia obj, (opcionalmente) lê resposta e fecha."""
    from socket import socket, AF_INET, SOCK_STREAM
    s = socket(AF_INET, SOCK_STREAM)
    s.connect(addr)
    send_obj(s, obj)
    reply = recv_obj(s) if expect_reply else None
    s.close()
    return reply
