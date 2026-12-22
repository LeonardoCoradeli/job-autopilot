# Guia do Projeto — `job-autopilot`

> Sistema event-driven para automação de busca de vagas, triagem de e-mails (IMAP IDLE) e ponte remota via Telegram integrada ao `agy` CLI (ou API HTTP plugável), usando **NATS JetStream** como barramento durável de eventos, KV e Dead-Letter Queue.

## Regras Principais
1. **NATS JetStream obrigatório:** Toda mensageria assíncrona, buffer de notificações, estado de ações (`A1..An`), lotes (`L1..Ln`) e DLQ (`VAGAS_DLQ`) passam por `EventBusProtocol` (`NatsJetStreamBus` em produção, `InMemoryEventBus` em testes unitários). **Nunca** introduza SQLite como fila de eventos.
2. **Proteção do funil:** Nunca grave vagas descobertas no `vagas.db` ou no grafo do `Organizador de vagas` antes do envio/confirmação explícita do usuário.
3. **Subagentes:** Sempre usar `Model: "flash"` ao delegar tarefas em paralelo.
4. **Testes:** Sempre rodar `PYTHONPATH=src python3 -m unittest discover -s tests -v` antes de qualquer commit.
