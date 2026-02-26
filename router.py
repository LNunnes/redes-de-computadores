"""
router.py - Roteador do Chat Mini-NET (Fase 3)
Projeto Integrador - Implementação de Pilha de Protocolos sobre UDP

O Roteador opera na Camada de Rede (Camada 3):
  - Recebe um Quadro, valida o CRC.
  - Abre o Pacote e lê o endereço VIP de destino.
  - Consulta a tabela de roteamento estática.
  - Decrementa o TTL.
  - Reenvia o Quadro ao destino real (IP:Porta).

Fluxo:
  Cliente → Roteador (porta 8000) → Servidor (porta 9000)
  Servidor → Roteador (porta 8000) → Cliente (porta efêmera)

Uso:
  python router.py
"""

import socket
import threading
import time

from protocol import Quadro, enviar_pela_rede_ruidosa

# ─────────────────────────── Configurações ───────────────────────────
ROTEADOR_IP   = "127.0.0.1"
ROTEADOR_PORT = 8000
BUFFER_SIZE   = 65535

# Tabela de Roteamento Estática: VIP → (IP real, Porta real)
TABELA_ROTEAMENTO = {
    "SERVIDOR":  ("127.0.0.1", 9000),
}

# ─────────────────────────── Cores ───────────────────────────────────
R  = "\033[91m"
Y  = "\033[93m"
G  = "\033[92m"
B  = "\033[94m"
C  = "\033[96m"
DIM= "\033[90m"
RST= "\033[0m"

def log(camada, msg):
    cores = {"REDE": B, "ENLACE": C, "ERRO": R, "INFO": G, "WARN": Y}
    cor = cores.get(camada, G)
    ts  = time.strftime("%H:%M:%S")
    print(f"{cor}[{ts}][ROTEADOR ][{camada:7s}] {msg}{RST}")

# Mapa dinâmico: VIP_CLIENTE → (IP, Porta) aprendido dos pacotes
mapa_clientes = {}
lock_mapa     = threading.Lock()


def rotear_quadro(dados_brutos: bytes, addr_origem: tuple, sock: socket.socket):
    """
    Processa um quadro recebido:
      1. Valida CRC (Enlace).
      2. Lê VIPs e TTL (Rede).
      3. Consulta tabela e encaminha.
    """
    # ── Camada de Enlace ─────────────────────────────────────────────
    quadro_dict, crc_ok = Quadro.deserializar(dados_brutos)

    if not crc_ok:
        log("ENLACE", f"✗ CRC inválido! Quadro descartado de {addr_origem}.")
        return

    log("ENLACE", f"✓ CRC OK | de {addr_origem}")

    pacote_dict = quadro_dict.get("data", {})

    # ── Camada de Rede ────────────────────────────────────────────────
    src_vip = pacote_dict.get("src_vip", "DESCONHECIDO")
    dst_vip = pacote_dict.get("dst_vip", "")
    ttl     = pacote_dict.get("ttl", 0)

    # Aprende endereço real do cliente pelo VIP de origem
    with lock_mapa:
        if src_vip not in TABELA_ROTEAMENTO and src_vip not in mapa_clientes:
            mapa_clientes[src_vip] = addr_origem
            log("REDE", f"Aprendido: {src_vip} → {addr_origem}")

    log("REDE", f"Roteando: {src_vip} → {dst_vip} | TTL={ttl}")

    # Verifica TTL
    if ttl <= 1:
        log("REDE", f"TTL expirado ({ttl})! Pacote descartado (src={src_vip}).")
        return

    # Decrementa TTL e reconstrói quadro
    pacote_dict["ttl"] = ttl - 1
    quadro_dict["data"] = pacote_dict

    # Re-serializa o quadro (recalcula CRC pois TTL mudou)
    from protocol import Quadro as Q
    novo_quadro = Q(
        src_mac=quadro_dict["src_mac"],
        dst_mac=quadro_dict["dst_mac"],
        pacote_dict=pacote_dict
    )
    bytes_saida = novo_quadro.serializar()

    # ── Consulta tabela de roteamento ────────────────────────────────
    addr_destino = TABELA_ROTEAMENTO.get(dst_vip)
    if addr_destino is None:
        with lock_mapa:
            addr_destino = mapa_clientes.get(dst_vip)

    if addr_destino is None:
        log("REDE", f"✗ Destino VIP '{dst_vip}' não encontrado na tabela. Descartado.")
        return

    log("REDE", f"Encaminhando para {addr_destino} | TTL={ttl-1}")

    # ── Encaminha pelo canal ruidoso ──────────────────────────────────
    enviar_pela_rede_ruidosa(sock, bytes_saida, addr_destino)


def iniciar_roteador():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((ROTEADOR_IP, ROTEADOR_PORT))

    print(f"\n{B}{'='*55}")
    print(f"  Mini-NET Roteador  |  UDP  |  {ROTEADOR_IP}:{ROTEADOR_PORT}")
    print(f"  Tabela estática: {TABELA_ROTEAMENTO}")
    print(f"{'='*55}{RST}\n")

    log("INFO", "Roteador aguardando pacotes...")

    while True:
        try:
            dados, addr = sock.recvfrom(BUFFER_SIZE)
            t = threading.Thread(
                target=rotear_quadro,
                args=(dados, addr, sock),
                daemon=True
            )
            t.start()
        except KeyboardInterrupt:
            log("INFO", "Roteador encerrado.")
            break
        except Exception as e:
            log("ERRO", f"Exceção: {e}")

    sock.close()


if __name__ == "__main__":
    iniciar_roteador()
