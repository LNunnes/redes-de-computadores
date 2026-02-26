# Mini-NET Chat — Projeto Integrador

> Chat implementado sobre UDP com pilha de protocolos customizada:  
> **Enlace (CRC32) → Rede (TTL/VIP) → Transporte (Stop-and-Wait) → Aplicação (JSON)**

---

> Vídeo: https://youtu.be/XVpYY7-7ZEI

## Estrutura de Arquivos

```
.
├── protocolo.py   # Biblioteca base (fornecida pelo professor – NÃO MODIFICAR)
├── server.py      # Servidor do chat
├── client.py      # Cliente do chat
├── router.py      # Roteador intermediário (Fase 3)
└── README.md      # Este arquivo
```

---

## Pré-requisitos

- Python 3.8+  
- Apenas bibliotecas padrão (`socket`, `threading`, `json`, `zlib`, `random`, `time`, `sys`)

---

## Como Executar

### Fases 1 e 2 — Direto Cliente → Servidor

Abra **dois terminais**:

**Terminal 1 – Servidor:**
```bash
python server.py
```

**Terminal 2 – Cliente:**
```bash
python client.py Alice
```

> O cliente se conecta diretamente ao servidor na porta `9000`.

---

### Fase 3 — Com Roteador (Cliente → Roteador → Servidor)

Abra **três terminais**:

**Terminal 1 – Servidor:**
```bash
python server.py
```

**Terminal 2 – Roteador:**
```bash
python router.py
```

**Terminal 3 – Cliente:**

Antes de rodar, edite `client.py` e altere:
```python
DESTINO_PORT = 8000   # aponta para o roteador
```
Depois execute:
```bash
python client.py Alice
```

---

## Configurações Ajustáveis

### `protocolo.py`
| Variável | Padrão | Descrição |
|---|---|---|
| `PROBABILIDADE_PERDA` | `0.2` | 20% de chance de o pacote ser perdido |
| `PROBABILIDADE_CORRUPCAO` | `0.2` | 20% de chance de corrupção de bits |
| `LATENCIA_MIN` / `LATENCIA_MAX` | `0.1` / `0.5` s | Faixa de latência simulada |

### `client.py`
| Variável | Padrão | Descrição |
|---|---|---|
| `DESTINO_PORT` | `9000` | Porta do servidor (ou `8000` para roteador) |
| `TIMEOUT_ACK` | `3` s | Tempo de espera por ACK antes de retransmitir |
| `MAX_RETRANS` | `10` | Máximo de retransmissões por mensagem |

---

## Arquitetura em Camadas

```
┌─────────────────────────────────────────────────┐
│  APLICAÇÃO  │ JSON: {type, sender, message, ts}  │
├─────────────────────────────────────────────────┤
│  TRANSPORTE │ Segmento: seq_num, is_ack, payload  │
│             │ Stop-and-Wait + Timeout + ACK        │
├─────────────────────────────────────────────────┤
│  REDE       │ Pacote: src_vip, dst_vip, ttl, data │
│             │ Endereçamento virtual + roteamento   │
├─────────────────────────────────────────────────┤
│  ENLACE     │ Quadro: src_mac, dst_mac, fcs, data  │
│             │ CRC32 (zlib) para integridade        │
├─────────────────────────────────────────────────┤
│  FÍSICA     │ enviar_pela_rede_ruidosa()           │
│             │ Simula perda, corrupção e latência   │
└─────────────────────────────────────────────────┘
```

### Encapsulamento (Bonecas Russas)

```
Quadro {
  src_mac, dst_mac, fcs,
  data: Pacote {
    src_vip, dst_vip, ttl,
    data: Segmento {
      seq_num, is_ack,
      payload: { type, sender, message, timestamp }
    }
  }
}
```

---

## Mecanismos de Resiliência

| Problema | Detectado por | Tratado por |
|---|---|---|
| Corrupção de bits | CRC32 na Camada de Enlace | Quadro descartado silenciosamente |
| Perda de pacote | Timeout na Camada de Transporte | Retransmissão Stop-and-Wait |
| Duplicata | Número de sequência (0/1) | Reenvia ACK, descarta dado |
| TTL expirado | Camada de Rede | Pacote descartado com log |

---

## Legenda de Cores nos Logs

| Cor | Camada / Evento |
|---|---|
| 🟢 Verde | Aplicação (mensagem recebida com sucesso) |
| 🟡 Amarelo | Transporte (retransmissões, timeouts) |
| 🔵 Azul | Rede (roteamento, TTL) |
| 🩵 Ciano | Enlace (CRC, MACs) |
| 🔴 Vermelho | Erros (CRC inválido, TTL expirado, falha) |
| ⚫ Cinza | Física (bytes transmitidos, drops, ruído) |

---

## Exemplo de Log

```
[10:42:01][APP       ] 💬 [10:42:01] Alice: Olá, mundo!
[10:42:01][ENLACE    ] ✓ CRC OK | src_mac=AA:BB:CC:DD:EE:FF
[10:42:01][REDE      ] Pacote: HOST_ALICE → SERVIDOR | TTL=8
[10:42:01][TRANSPORTE] ✓ Segmento seq=0 recebido (esperado=0)
[10:42:01][TRANSPORTE] Enviando ACK seq=0 para ('127.0.0.1', 54321)
   [FÍSICA] Tentando transmitir 312 bytes...
   [FÍSICA] ⚡ Interferência eletromagnética! Bits trocados.   ← corrupção
   [FÍSICA] Sinal enviado para o meio físico.
[10:42:04][TRANSPORTE] ⏱ Timeout! Retransmitindo seq=0...     ← retransmissão
[10:42:04][TRANSPORTE] ✓ ACK recebido para seq=0 na tentativa 2.
```

---

## Autores

Projeto desenvolvido como trabalho da disciplina de Redes de Computadores — UFG.
