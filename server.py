"""
server.py - Servidor do Chat Mini-NET
Projeto Integrador - Implementação de Pilha de Protocolos sobre UDP

Camadas implementadas (Top-Down):
  [APP]       JSON com type, sender, message, timestamp
  [TRANSPORTE] Segmento com SEQ/ACK (Stop-and-Wait)
  [REDE]       Pacote com VIP de origem/destino e TTL
  [ENLACE]     Quadro com MACs e CRC32 (FCS)
  [FÍSICA]     enviar_pela_rede_ruidosa() do protocolo.py

Suporte a imagens:
  - Recebe chunks IMG_CHUNK, remonta a imagem em memória
  - Exibe no terminal via climage (pip install climage)
  - Salva em disco como recebida_<filename>

Uso:
  python server.py
"""

import socket
import threading
import time
import base64
from protocol import Segmento, Pacote, Quadro, enviar_pela_rede_ruidosa

# ─────────────────────────── Configurações ───────────────────────────
SERVIDOR_IP   = "127.0.0.1"
SERVIDOR_PORT = 9000
BUFFER_SIZE   = 65535
TIMEOUT_ACK   = 3
MAX_RETRANS   = 10

VIP_SERVIDOR = "SERVIDOR"
MAC_SERVIDOR = "AA:BB:CC:DD:EE:01"
TTL_PADRAO   = 8

# ─────────────────────────── Verificação do climage ──────────────────
try:
    import climage
    CLIMAGE_DISPONIVEL = True
except ImportError:
    CLIMAGE_DISPONIVEL = False

# ─────────────────────────── Cores para log ──────────────────────────
R  = "\033[91m"
Y  = "\033[93m"
G  = "\033[92m"
B  = "\033[94m"
C  = "\033[96m"
M  = "\033[95m"   # Magenta – imagens
W  = "\033[97m"
DIM= "\033[90m"
RST= "\033[0m"

def log(nivel, camada, msg):
    cores = {"APP": G, "TRANSPORTE": Y, "REDE": B, "ENLACE": C,
             "ERRO": R, "FISICA": DIM, "IMG": M}
    cor = cores.get(camada, W)
    ts  = time.strftime("%H:%M:%S")
    print(f"{cor}[{ts}][{camada:10s}] {msg}{RST}")

# ─────────────────────────── Estado Global ───────────────────────────
# Rastreia SEQ esperado de cada cliente
seq_esperado = {}
lock_seq     = threading.Lock()

# Buffer de remontagem de imagens: img_id → {"chunks": {idx: b64}, "total": N, ...}
buffer_imagens = {}
lock_imagens   = threading.Lock()

# ─────────────────────────── Salvamento de Imagem ───────────────────

def exibir_imagem_no_terminal(dados_binarios: bytes, filename: str, remetente: str):
    """Salva a imagem recebida em disco."""
    nome_saida = f"recebida_{filename}"
    with open(nome_saida, "wb") as f:
        f.write(dados_binarios)

    log("IMG", "IMG", f"💾 Imagem de {remetente} salva em: {nome_saida}")
    print(f"\n{M}{'─'*60}")
    print(f"  🖼  Imagem de {remetente}: {filename}")
    print(f"  💾 Salva como: {nome_saida}")
    print(f"{'─'*60}{RST}\n")


def processar_chunk_imagem(payload: dict, addr):
    """
    Recebe um fragmento IMG_CHUNK, armazena no buffer e,
    quando todos chegarem, remonta e exibe a imagem.
    """
    img_id       = payload.get("img_id", "")
    chunk_idx    = payload.get("chunk_idx", 0)
    total_chunks = payload.get("total_chunks", 1)
    chunk_b64    = payload.get("message", "")
    filename     = payload.get("filename", "imagem.png")
    remetente    = payload.get("sender", "?")
    timestamp    = payload.get("timestamp", "")

    log("IMG", "IMG",
        f"[{timestamp}] Chunk {chunk_idx+1}/{total_chunks} recebido | "
        f"img_id={img_id}")

    with lock_imagens:
        if img_id not in buffer_imagens:
            buffer_imagens[img_id] = {
                "chunks":   {},
                "total":    total_chunks,
                "filename": filename,
                "sender":   remetente
            }

        buffer_imagens[img_id]["chunks"][chunk_idx] = chunk_b64

        chunks_recebidos = len(buffer_imagens[img_id]["chunks"])
        total            = buffer_imagens[img_id]["total"]

        log("IMG", "IMG",
            f"Buffer: {chunks_recebidos}/{total} chunks para img_id={img_id}")

        if chunks_recebidos == total:
            # Todos os chunks chegaram — remonta
            log("IMG", "IMG", f"✓ Imagem completa! Remontando {filename}...")

            buf = buffer_imagens.pop(img_id)
            b64_completo = "".join(
                buf["chunks"][i] for i in range(buf["total"])
            )
            dados_binarios = base64.b64decode(b64_completo)

            # Exibe fora do lock para não bloquear
            threading.Thread(
                target=exibir_imagem_no_terminal,
                args=(dados_binarios, buf["filename"], buf["sender"]),
                daemon=True
            ).start()


# ─────────────────────────── Camada de Aplicação ─────────────────────

def processar_aplicacao(payload: dict, addr):
    """Interpreta o payload JSON e despacha para o handler correto."""
    tipo      = payload.get("type", "?")
    remetente = payload.get("sender", "?")
    mensagem  = payload.get("message", "")
    timestamp = payload.get("timestamp", "")

    if tipo == "MSG":
        log("APP", "APP", f"💬 [{timestamp}] {remetente}: {mensagem}")

    elif tipo == "IMG_CHUNK":
        processar_chunk_imagem(payload, addr)

    elif tipo == "HELLO":
        log("APP", "APP", f"👋 Cliente {remetente} conectado de {addr}")

    elif tipo == "BYE":
        log("APP", "APP", f"🚪 Cliente {remetente} desconectou de {addr}")

    else:
        log("APP", "APP", f"Tipo desconhecido: {tipo} de {addr}")


# ─────────────────────────── Montagem de ACK ─────────────────────────

def montar_ack(seq_num: int, dst_mac: str, dst_vip: str) -> bytes:
    """Monta e serializa um quadro de ACK completo."""
    payload_app = {"type": "ACK"}
    seg    = Segmento(seq_num=seq_num, is_ack=True, payload=payload_app)
    pkt    = Pacote(VIP_SERVIDOR, dst_vip, TTL_PADRAO, seg.to_dict())
    quadro = Quadro(MAC_SERVIDOR, dst_mac, pkt.to_dict())
    return quadro.serializar()


def enviar_ack(sock: socket.socket, seq_num: int, addr: tuple,
               dst_mac: str, dst_vip: str):
    ack_bytes = montar_ack(seq_num, dst_mac, dst_vip)
    log("TRANSPORTE", "TRANSPORTE", f"Enviando ACK seq={seq_num} para {addr}")
    enviar_pela_rede_ruidosa(sock, ack_bytes, addr)


# ─────────────────────────── Pipeline de Recepção ────────────────────

def processar_quadro(dados_brutos: bytes, addr: tuple, sock: socket.socket):
    """
    Desencapsula um quadro recebido por todas as camadas:
      bytes → Enlace (CRC) → Rede (TTL/VIP) → Transporte (SEQ) → App
    """
    # ── Camada de Enlace ─────────────────────────────────────────────
    quadro_dict, crc_ok = Quadro.deserializar(dados_brutos)

    if not crc_ok:
        log("ERRO", "ENLACE", f"✗ Erro de CRC! Quadro descartado de {addr}.")
        return

    src_mac = quadro_dict.get("src_mac", "??")
    log("ENLACE", "ENLACE", f"✓ CRC OK | src_mac={src_mac}")

    pacote_dict = quadro_dict.get("data", {})

    # ── Camada de Rede ────────────────────────────────────────────────
    src_vip = pacote_dict.get("src_vip", "DESCONHECIDO")
    dst_vip = pacote_dict.get("dst_vip", VIP_SERVIDOR)
    ttl     = pacote_dict.get("ttl", 0)

    if ttl <= 0:
        log("ERRO", "REDE", f"TTL expirado! Pacote de {src_vip} descartado.")
        return

    log("REDE", "REDE", f"Pacote: {src_vip} → {dst_vip} | TTL={ttl}")

    segmento_dict = pacote_dict.get("data", {})

    # ── Camada de Transporte ──────────────────────────────────────────
    seq_num = segmento_dict.get("seq_num", -1)
    is_ack  = segmento_dict.get("is_ack", False)
    payload = segmento_dict.get("payload", {})

    if is_ack:
        log("TRANSPORTE", "TRANSPORTE", f"ACK recebido (seq={seq_num}) – ignorando.")
        return

    # Usa o VIP de origem como chave — garante identificação correta
    # mesmo quando todos os pacotes chegam pelo mesmo endereço do roteador
    with lock_seq:
        esperado = seq_esperado.get(src_vip, 0)

    if seq_num == esperado:
        log("TRANSPORTE", "TRANSPORTE",
            f"✓ Segmento seq={seq_num} OK (esperado={esperado})")

        processar_aplicacao(payload, addr)

        with lock_seq:
            seq_esperado[src_vip] = 1 - esperado

        enviar_ack(sock, seq_num, addr, src_mac, src_vip)

    else:
        # Duplicata → reenvia ACK do último aceito
        log("TRANSPORTE", "TRANSPORTE",
            f"⚠ Duplicata seq={seq_num} (esperado={esperado}). Reenviando ACK.")
        enviar_ack(sock, 1 - esperado, addr, src_mac, src_vip)


# ─────────────────────────── Loop Principal ──────────────────────────

def iniciar_servidor():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((SERVIDOR_IP, SERVIDOR_PORT))

    print(f"\n{G}{'='*60}")
    print(f"  Mini-NET Chat Server  |  UDP  |  {SERVIDOR_IP}:{SERVIDOR_PORT}")
    print(f"  🖼  Suporte a imagens: ATIVO (imagens salvas em disco)")
    print(f"{'='*60}{RST}\n")

    log("APP", "APP", "Servidor aguardando conexões...")

    while True:
        try:
            dados, addr = sock.recvfrom(BUFFER_SIZE)
            t = threading.Thread(
                target=processar_quadro,
                args=(dados, addr, sock),
                daemon=True
            )
            t.start()
        except KeyboardInterrupt:
            log("APP", "APP", "Servidor encerrado pelo usuário.")
            break
        except Exception as e:
            log("ERRO", "ERRO", f"Exceção no loop principal: {e}")

    sock.close()


if __name__ == "__main__":
    iniciar_servidor()