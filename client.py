"""
client.py - Cliente do Chat Mini-NET
Projeto Integrador - Implementação de Pilha de Protocolos sobre UDP

Camadas implementadas (Top-Down):
  [APP]        JSON com type, sender, message, timestamp
  [TRANSPORTE] Stop-and-Wait com SEQ, ACK e Timeout + retransmissão
  [REDE]       Pacote com VIP de origem/destino e TTL
  [ENLACE]     Quadro com MACs e CRC32 (FCS)
  [FÍSICA]     enviar_pela_rede_ruidosa() do protocolo.py

Suporte a imagens:
  - Digite: /img caminho/para/imagem.png
  - A imagem é convertida para Base64 e fragmentada em chunks de 32KB
  - O servidor remonta e exibe no terminal via climage

Uso:
  python client.py <nome_do_usuario>
  python client.py Alice
"""

import socket
import threading
import time
import sys
import os
import base64
import math

from protocol import Segmento, Pacote, Quadro, enviar_pela_rede_ruidosa

# ─────────────────────────── Configurações ───────────────────────────
DESTINO_IP   = "127.0.0.1"
DESTINO_PORT = 8000        # porta do roteador (Fase 3) ou servidor (Fase 1-2)

BUFFER_SIZE   = 65535
TIMEOUT_ACK   = 5          # segundos aguardando ACK (maior por causa dos chunks)
MAX_RETRANS   = 10

# Tamanho máximo de cada chunk de imagem em bytes
# 32KB de dados binários → ~43KB em Base64, seguro para o payload UDP
CHUNK_SIZE_BYTES = 32 * 1024

# Endereços Virtuais (Camada de Rede)
VIP_SERVIDOR = "SERVIDOR"
VIP_CLIENTE  = "HOST_A"

# Endereços MAC fictícios (Camada de Enlace)
MAC_CLIENTE  = "AA:BB:CC:DD:EE:FF"
MAC_SERVIDOR = "AA:BB:CC:DD:EE:01"

TTL_PADRAO   = 8

# ─────────────────────────── Cores para log ──────────────────────────
R  = "\033[91m"
Y  = "\033[93m"
G  = "\033[92m"
B  = "\033[94m"
C  = "\033[96m"
W  = "\033[97m"
DIM= "\033[90m"
RST= "\033[0m"

def log(nivel, camada, msg):
    cores = {"APP": G, "TRANSPORTE": Y, "REDE": B, "ENLACE": C, "ERRO": R, "FISICA": DIM}
    cor = cores.get(camada, W)
    ts  = time.strftime("%H:%M:%S")
    print(f"{cor}[{ts}][{camada:10s}] {msg}{RST}")

# ─────────────────────────── Estado Global ───────────────────────────
seq_num_envio = 0
ack_recebido  = threading.Event()
lock_seq      = threading.Lock()

nome_usuario  = "Anonimo"
sock          = None

# ─────────────────────────── Empacotamento Genérico ──────────────────

def _empacotar_payload(payload_app: dict, seq_num: int) -> bytes:
    """Encapsula qualquer payload JSON em todas as camadas do protocolo."""
    seg    = Segmento(seq_num=seq_num, is_ack=False, payload=payload_app)
    pkt    = Pacote(VIP_CLIENTE, VIP_SERVIDOR, TTL_PADRAO, seg.to_dict())
    quadro = Quadro(MAC_CLIENTE, MAC_SERVIDOR, pkt.to_dict())
    return quadro.serializar()


def empacotar_mensagem(mensagem: str, seq_num: int) -> bytes:
    """Encapsula mensagem de texto."""
    payload_app = {
        "type":      "MSG",
        "sender":    nome_usuario,
        "message":   mensagem,
        "timestamp": time.strftime("%H:%M:%S")
    }
    log("APP", "APP", f"Payload MSG: sender={nome_usuario} | msg={mensagem[:40]}")
    log("TRANSPORTE", "TRANSPORTE", f"Segmento criado: seq={seq_num}, is_ack=False")
    log("REDE", "REDE", f"Pacote: {VIP_CLIENTE} → {VIP_SERVIDOR} TTL={TTL_PADRAO}")
    bytes_quadro = _empacotar_payload(payload_app, seq_num)
    log("ENLACE", "ENLACE",
        f"Quadro CRC32 | {len(bytes_quadro)} bytes | "
        f"src={MAC_CLIENTE} dst={MAC_SERVIDOR}")
    return bytes_quadro


def empacotar_controle(tipo: str, seq_num: int) -> bytes:
    """Empacota mensagens de controle (HELLO, BYE)."""
    payload_app = {
        "type":      tipo,
        "sender":    nome_usuario,
        "message":   "",
        "timestamp": time.strftime("%H:%M:%S")
    }
    return _empacotar_payload(payload_app, seq_num)


def empacotar_chunk_imagem(chunk_b64: str, seq_num: int,
                            img_id: str, chunk_idx: int,
                            total_chunks: int, filename: str) -> bytes:
    """
    Empacota um fragmento de imagem.
    Campos extras no payload permitem que o servidor remonte a imagem.
    """
    payload_app = {
        "type":         "IMG_CHUNK",
        "sender":       nome_usuario,
        "message":      chunk_b64,        # dados Base64 do fragmento
        "timestamp":    time.strftime("%H:%M:%S"),
        "img_id":       img_id,           # ID único da transferência
        "chunk_idx":    chunk_idx,        # índice deste fragmento (0-based)
        "total_chunks": total_chunks,     # total de fragmentos
        "filename":     filename          # nome original do arquivo
    }
    log("APP", "APP",
        f"Chunk {chunk_idx+1}/{total_chunks} | img_id={img_id} | "
        f"{len(chunk_b64)} chars Base64")
    return _empacotar_payload(payload_app, seq_num)


# ─────────────────────────── Stop-and-Wait ───────────────────────────

def enviar_com_garantia(bytes_quadro: bytes, seq_num: int) -> bool:
    """Stop-and-Wait: envia e aguarda ACK com retransmissão automática."""
    global sock

    for tentativa in range(1, MAX_RETRANS + 1):
        ack_recebido.clear()
        log("TRANSPORTE", "TRANSPORTE",
            f"Enviando seq={seq_num} (tentativa {tentativa}/{MAX_RETRANS})")
        enviar_pela_rede_ruidosa(sock, bytes_quadro, (DESTINO_IP, DESTINO_PORT))

        if ack_recebido.wait(timeout=TIMEOUT_ACK):
            log("TRANSPORTE", "TRANSPORTE",
                f"✓ ACK recebido para seq={seq_num} na tentativa {tentativa}.")
            return True
        else:
            log("TRANSPORTE", "TRANSPORTE",
                f"⏱ Timeout! Retransmitindo seq={seq_num}...")

    log("ERRO", "TRANSPORTE",
        f"✗ Falha após {MAX_RETRANS} tentativas. Pacote descartado.")
    return False


def enviar_e_avancar_seq(bytes_quadro: bytes) -> bool:
    """Envia um quadro e, se ACK confirmado, avança o número de sequência."""
    global seq_num_envio
    with lock_seq:
        seq_atual = seq_num_envio

    sucesso = enviar_com_garantia(bytes_quadro, seq_atual)
    if sucesso:
        with lock_seq:
            seq_num_envio = 1 - seq_num_envio
    return sucesso


# ─────────────────────────── Envio de Imagem ─────────────────────────

def enviar_imagem(caminho: str):
    """
    Lê uma imagem do disco, converte para Base64,
    fragmenta em chunks e envia cada um com Stop-and-Wait.
    """
    if not os.path.isfile(caminho):
        log("ERRO", "APP", f"Arquivo não encontrado: {caminho}")
        return

    ext = os.path.splitext(caminho)[1].lower()
    exts_suportadas = {".png", ".jpg", ".jpeg", ".gif", ".bmp", ".webp"}
    if ext not in exts_suportadas:
        log("ERRO", "APP", f"Extensão '{ext}' não suportada. Use: {exts_suportadas}")
        return

    filename = os.path.basename(caminho)

    # Lê e converte para Base64
    with open(caminho, "rb") as f:
        dados_binarios = f.read()

    b64_completo  = base64.b64encode(dados_binarios).decode("utf-8")
    tamanho_total = len(b64_completo)
    total_chunks  = math.ceil(tamanho_total / CHUNK_SIZE_BYTES)

    # ID único para esta transferência
    img_id = f"{nome_usuario}_{int(time.time())}"

    log("APP", "APP",
        f"🖼 Enviando imagem: {filename} | "
        f"{len(dados_binarios)/1024:.1f} KB | "
        f"{total_chunks} fragmento(s)")

    for i in range(total_chunks):
        inicio = i * CHUNK_SIZE_BYTES
        fim    = inicio + CHUNK_SIZE_BYTES
        chunk  = b64_completo[inicio:fim]

        with lock_seq:
            seq_atual = seq_num_envio

        bytes_quadro = empacotar_chunk_imagem(
            chunk, seq_atual, img_id, i, total_chunks, filename
        )

        sucesso = enviar_e_avancar_seq(bytes_quadro)
        if not sucesso:
            log("ERRO", "APP",
                f"✗ Falha no chunk {i+1}/{total_chunks}. Envio cancelado.")
            return

    log("APP", "APP",
        f"✓ Imagem '{filename}' enviada com sucesso ({total_chunks} chunks)!")


# ─────────────────────────── Thread Receptora ────────────────────────

def receber_loop():
    """Escuta ACKs do servidor em background."""
    while True:
        try:
            dados, addr = sock.recvfrom(BUFFER_SIZE)

            quadro_dict, crc_ok = Quadro.deserializar(dados)
            if not crc_ok:
                log("ERRO", "ENLACE", f"✗ ACK com CRC inválido de {addr}. Descartado.")
                continue

            pacote_dict   = quadro_dict.get("data", {})
            segmento_dict = pacote_dict.get("data", {})

            is_ack  = segmento_dict.get("is_ack", False)
            seq_ack = segmento_dict.get("seq_num", -1)

            if is_ack:
                with lock_seq:
                    esperado = seq_num_envio
                if seq_ack == esperado:
                    log("TRANSPORTE", "TRANSPORTE", f"✓ ACK confirmado seq={seq_ack}")
                    ack_recebido.set()
                else:
                    log("TRANSPORTE", "TRANSPORTE",
                        f"⚠ ACK seq={seq_ack} fora de ordem (esperado={esperado}). Ignorado.")

        except OSError:
            break
        except Exception as e:
            log("ERRO", "ERRO", f"Erro na thread receptora: {e}")


# ─────────────────────────── Loop de Chat ────────────────────────────

def chat_loop():
    global seq_num_envio

    print(f"\n{G}{'='*60}")
    print(f"  Mini-NET Chat  |  Usuário: {nome_usuario}")
    print(f"  Comandos:")
    print(f"    <mensagem>        → envia texto (emojis funcionam! 🚀)")
    print(f"    /img <caminho>    → envia imagem (png, jpg, gif...)")
    print(f"    sair              → encerra")
    print(f"{'='*60}{RST}\n")

    # Envia HELLO
    hello_bytes = empacotar_controle("HELLO", seq_num_envio)
    enviar_e_avancar_seq(hello_bytes)

    while True:
        try:
            texto = input(f"{G}{nome_usuario}> {RST}").strip()
        except (EOFError, KeyboardInterrupt):
            texto = "sair"

        if not texto:
            continue

        # ── Comando: sair ─────────────────────────────────────────────
        if texto.lower() == "sair":
            bye_bytes = empacotar_controle("BYE", seq_num_envio)
            enviar_pela_rede_ruidosa(sock, bye_bytes, (DESTINO_IP, DESTINO_PORT))
            log("APP", "APP", "Desconectando...")
            break

        # ── Comando: /img <caminho> ───────────────────────────────────
        if texto.lower().startswith("/img "):
            caminho = texto[5:].strip()
            enviar_imagem(caminho)
            continue

        # ── Mensagem de texto normal ──────────────────────────────────
        bytes_quadro = empacotar_mensagem(texto, seq_num_envio)
        enviar_e_avancar_seq(bytes_quadro)


# ─────────────────────────── Ponto de Entrada ─────────────────────────

def main():
    global nome_usuario, sock, VIP_CLIENTE

    if len(sys.argv) >= 2:
        nome_usuario = sys.argv[1]
        VIP_CLIENTE  = f"HOST_{nome_usuario.upper()}"

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("0.0.0.0", 0))

    t = threading.Thread(target=receber_loop, daemon=True)
    t.start()

    chat_loop()

    sock.close()
    print(f"{Y}Conexão encerrada.{RST}")


if __name__ == "__main__":
    main()