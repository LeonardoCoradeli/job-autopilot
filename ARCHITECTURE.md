# Arquitetura Técnica — `job-autopilot`

Este documento especifica a topologia **NATS JetStream**, o contrato de subjects, os buckets Key-Value (KV), a política de *retry* com *backoff* progressivo, o fluxo da *Dead-Letter Queue* (DLQ) e os limites de responsabilidade entre camadas.

---

## 1. Princípios Arquiteturais

1. **NATS JetStream como espinha dorsal:** Toda mensageria assíncrona, buffer de notificações, estado de ações individuais (`A1..An`), lotes (`L1..Ln`) e fila de erros (`VAGAS_DLQ`) trafega exclusivamente via `EventBusProtocol` (`NatsJetStreamBus` em produção, `InMemoryEventBus` em testes unitários). **Não existe fila baseada em SQLite.**
2. **Proteção do funil e honestidade:** Vagas descobertas e rascunhos pendentes residem nos buckets KV do JetStream até aprovação explícita (`SIM ...`). Somente após aprovação/despacho confirmado ocorre persistência no funil definitivo (`vagas.db` / grafo).
3. **Desacoplamento do provedor de IA (`AgentProvider`):** O roteador do Telegram e os workers NATS não dependem de detalhes de CLI ou HTTP; eles consomem uma interface única capaz de alternar entre `agy CLI` (desktop local) e `HTTP API` (Raspberry Pi / Home Lab).
4. **Higiene de atenção (2 destinos no Telegram):**
   - **Chat Privado de Comando:** interações síncronas (`/status`, `/funil`, `/fila`, `/atualizar`, `/erros`, `/reprocessar`, `VER ...`, `SIM ...`, `PULAR ...` e linguagem natural).
   - **Canal de Notificações:** apenas *digests* consolidados a cada **15 minutos** na janela ativa das **13h às 22h** (horário local). Fora dessa janela, eventos aguardam no bucket `vagas_notif_buffer`.

---

## 2. Topologia NATS JetStream

### 2.1 Streams

| Stream | Subjects Capturados | Retenção / Política | Propósito |
| :--- | :--- | :--- | :--- |
| **`VAGAS_EVENTS`** | `vagas.notify.*`, `vagas.dispatch.requested` | `LimitsPolicy`, `StorageType.FILE`, `AckPolicy.EXPLICIT` | Barramento principal para notificações de oportunidades/e-mails e solicitações de disparo aprovadas pelo usuário. |
| **`VAGAS_DLQ`** | `dlq.*` | `LimitsPolicy`, `StorageType.FILE`, retenção longa para auditoria e replay | Armazena mensagens que esgotaram o número máximo de entregas ou falharam com erro não recuperável. |

> Configuração do servidor em [`deploy/nats/nats-server.conf`](deploy/nats/nats-server.conf): porta cliente `4222`, monitoramento HTTP `8222`, armazenamento JetStream em `/data/jetstream` (`max_mem_store: 128MB`, `max_file_store: 1GB`).

### 2.2 Catálogo de Subjects

| Subject | Produtor | Consumidor | Descrição |
| :--- | :--- | :--- | :--- |
| `vagas.notify.email` | Listener IMAP IDLE (Fase 2) | Telegram Bridge / Digest Buffer | Retornos de processos seletivos, convites de entrevista ou atualizações recebidas por e-mail. |
| `vagas.notify.opportunity` | Coletor GitHub BR + Gates (Fase 3) | Telegram Bridge / Digest Buffer | Nova vaga aprovada nos *gates* determinísticos pronta para avaliação do candidato. |
| `vagas.notify.digest` | Digest Scheduler (15 min / 13h–22h) | Telegram Channel Publisher | Evento consolidado contendo o lote de notificações acumuladas para envio no Canal de Notificações. |
| `vagas.notify.*` | Qualquer produtor de alerta | Digest / Roteador | Padrão wildcard capturado pelo stream `VAGAS_EVENTS` para eventos de notificação e triagem. |
| `vagas.dispatch.requested` | Bot Telegram (`SIM A1`, `SIM L1`, `SIM TODAS`) | Dispatch Worker (`SMTP` / `gh`, Fase 4) | Solicitação formal de execução após aprovação humana explícita. Contém `action_id`, `batch_id` (se aplicável), payload aprovado e metadados de idempotência. |
| `dlq.<subject_original>` (ex.: `dlq.vagas.dispatch.requested`) | Worker / Error Handler ao atingir `max_deliver` | Comando `/erros` e `/reprocessar` | Cópia estruturada da mensagem falha com envelope de erro, stack/motivo, `attempts` e timestamp original. |

---

## 3. Buckets Key-Value (`JetStream KV`)

| Bucket | Chave (Exemplo) | Conteúdo Armazenado | Papel no Sistema |
| :--- | :--- | :--- | :--- |
| **`vagas_state`** | `cursor:imap`, `health:bot`, `counter:action_seq`, `last_digest_at` | Estado operacional global, ponteiros de leitura, última execução do scheduler e contadores monotônicos para gerar códigos curtos (`A1..An`, `L1..Ln`). | Evita duplicidade entre reinícios do processo (`systemd`) e mantém estado persistente fora da memória RAM. |
| **`vagas_actions`** | `A1`, `A2`, `A42` | Objeto completo da ação pendente: `id`, `kind` (`opportunity` \| `email_reply` \| `dispatch`), `title`, `company`, `source_url`, `match_summary`, `status` (`pending` \| `approved` \| `skipped` \| `dispatched` \| `failed`), `created_at`, `payload`. | Permite inspeção rápida via `VER A1`, aprovação via `SIM A1 A2` e descarte via `PULAR A1` sem consultar bancos externos. |
| **`vagas_batches`** | `L1`, `L2` | Agrupamento lógico de ações (`action_ids: ["A1", "A2", ...]`), título do lote, janela de geração e status (`open` \| `approved` \| `skipped`). | Habilita aprovação ou descarte em lote via `SIM L1` ou `PULAR L1`. |
| **`vagas_notif_buffer`** | `<ts>_<event_id>` ou `pending:<event_id>` | Eventos `vagas.notify.*` aguardando o próximo ciclo do **Digest Scheduler** (a cada 15 min entre **13h–22h**). | Garante silêncio noturno/matinal (22h01–12h59) sem perder nenhum evento e consolida múltiplas notificações em uma única mensagem organizada no canal. |

---

## 4. Fluxo de Retry, Backoff e Dead-Letter Queue (DLQ)

### 4.1 Tabela de Backoff Progressivo

Quando o processamento de uma mensagem em `VAGAS_EVENTS` falha por erro transitório (ex.: timeout de API externa, oscilação SMTP, erro temporário do provedor de IA), o consumidor não descarta nem confirma (`ack`) a mensagem imediatamente. Em vez disso, aplica `nak(delay=...)` seguindo a tabela fixa de backoff:

| Tentativa (`num_delivered`) | Atraso antes da próxima entrega (`nak` delay) | Ação ao falhar |
| :--- | :--- | :--- |
| **1ª falha** | `30s` (30 segundos) | Reagendamento imediato com delay de 30s |
| **2ª falha** | `120s` (2 minutos) | Reagendamento com delay de 2 min |
| **3ª falha** | `300s` (5 minutos) | Reagendamento com delay de 5 min |
| **4ª falha** | `900s` (15 minutos) | Reagendamento com delay de 15 min |
| **5ª falha** | `1800s` (30 minutos) | Reagendamento com delay de 30 min |
| **6ª falha (`> max_retries`)** | **Encerramento + DLQ** | Publica envelope de falha em `dlq.<subject_original>` (stream `VAGAS_DLQ`) e envia `ack()` no stream original para liberar a fila. |

### 4.2 Diagrama de Sequência — Retry e Replay da DLQ

```mermaid
sequenceDiagram
    participant P as Produtor
    participant JS as VAGAS_EVENTS
    participant W as Worker / Bridge
    participant DLQ as VAGAS_DLQ (dlq.*)
    participant U as Usuario (/erros, /reprocessar)

    P->>JS: Publica evento (ex.: vagas.dispatch.requested)
    JS->>W: Entrega mensagem (attempt 1)
    W--xW: Erro transitorio
    W->>JS: nak(delay=30s)

    Note over JS,W: Backoff: 30s -> 120s -> 300s -> 900s -> 1800s

    JS->>W: Entrega mensagem (ultima tentativa)
    W--xW: Falha persistente
    W->>DLQ: Publica em dlq.vagas.dispatch.requested (payload + erro + attempts)
    W->>JS: ack() no stream original

    U->>W: /erros (Chat Privado)
    W->>DLQ: Le mensagens pendentes na DLQ
    W-->>U: Lista IDs, subject original e motivo

    U->>W: /reprocessar [id|all]
    W->>DLQ: Consome item da DLQ
    W->>JS: Republica no subject original com replay_count + 1
    W->>DLQ: ack() no item reprocessado
```

### 4.3 Contrato do Envelope na DLQ (`dlq.*`)

Ao mover uma mensagem para `VAGAS_DLQ`, o envelope preserva integralmente a carga útil original para que o `/reprocessar` seja **idempotente e auditável**:

```json
{
  "dlq_id": "uuid-v4",
  "original_subject": "vagas.dispatch.requested",
  "failed_at": "2026-12-22T15:30:00Z",
  "attempts": 6,
  "error_type": "TimeoutError",
  "error_message": "Provider HTTP timeout after 30s",
  "replay_count": 0,
  "payload": {
    "action_id": "A1",
    "approved_by": "telegram_command_chat"
  }
}
```

### 4.4 Regras de Segurança no Replay (`/reprocessar`)

1. **Idempotência no destino:** consumidores de `vagas.dispatch.requested` devem verificar no `vagas_actions` se o `action_id` já possui `status == "dispatched"` antes de disparar e-mail ou comentário no GitHub novamente.
2. **Reset do contador de tentativas:** ao republicar da DLQ para `VAGAS_EVENTS`, a mensagem inicia um novo ciclo limpo de entregas no JetStream, incrementando `replay_count` nos metadados para visibilidade em `/erros`.
3. **Sem loops infinitos:** o replay é **sempre** acionado sob demanda via comando `/reprocessar` (ou filtro explícito por ID), nunca automaticamente em loop fechado.

---

## 5. Camadas do Código (`src/job_autopilot/`)

- **`bus/` (`EventBusProtocol`, `NatsJetStreamBus`, `InMemoryEventBus`):** abstrai publicação, assinatura *pull/push* com *ack/nak(delay)*, criação idempotente de streams/KV buckets e política de backoff + DLQ.
- **`bridge/` (`bot.py`, roteador de comandos, scheduler de digest 13h–22h):** gerencia *long polling* da Telegram Bot API, descoberta de `chat_id` (`--discover`), parsing de comandos curtos (`VER`, `SIM`, `PULAR`) e envio ao destino correto.
- **`providers/` (`AgentProvider`, `AgyCliProvider`, `HttpApiProvider`):** executa consultas de linguagem natural, triagem e análise de aderência de forma desacoplada do runtime local.
- **`config.py`:** carrega variáveis de ambiente (`.env` via `python-dotenv`), valida janelas de horário e constantes de backoff.
