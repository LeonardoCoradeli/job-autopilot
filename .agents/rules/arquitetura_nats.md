---
trigger: always_on
description: Arquitetura NATS JetStream, contratos de fila e proteção contra escrita prematura.
---

# Regras de Arquitetura (`job-autopilot`)

* **Barramento único:** `VAGAS_EVENTS` (`vagas.>`) e `VAGAS_DLQ` (`dlq.>`), além dos buckets KV `vagas_state`, `vagas_actions`, `vagas_batches` e `vagas_notif_buffer`.
* **Retry & DLQ:** Falhas de entrega (ex.: Telegram API indisponível) devem aplicar backoff exponencial (`30s, 120s, 300s, 900s, 1800s`) e mover para `dlq.<subject>` após esgotar `max_attempts`.
* **Zero dependências pesadas no bridge:** Manter `bridge/` apenas com stdlib + `EventBusProtocol` para rodar leve até em Raspberry Pi.
* **Subagentes:** Sempre usar `Model: "flash"`.
