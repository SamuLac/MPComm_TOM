import os

# Portas padrão (na AWS cada peer roda em uma VM própria, então todos usam as mesmas)
PEER_DATA_PORT   = int(os.environ.get('PEER_DATA_PORT', 6789))   # TCP: mensagens DATA/ACK entre peers
PEER_TCP_PORT    = int(os.environ.get('PEER_TCP_PORT', 5679))    # TCP: sinal de início vindo do servidor
N                = int(os.environ.get('N_PEERS', 6))             # número de peers
SERVER_ADDR      = os.environ.get('SERVER_ADDR', '34.203.80.210')  # <-- IP elástico da VM dos servidores
SERVER_PORT      = int(os.environ.get('SERVER_PORT', 5678))
GROUPMNGR_ADDR   = os.environ.get('GROUPMNGR_ADDR', SERVER_ADDR)
GROUPMNGR_TCP_PORT = int(os.environ.get('GROUPMNGR_TCP_PORT', 5680))

# Intervalo aleatório entre multicasts de um mesmo peer (ms), como no MPComm original
SEND_MIN_MS = 10
SEND_MAX_MS = 100
