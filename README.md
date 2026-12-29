# `job-autopilot`

**Autopilot event-driven para busca ativa de vagas, triagem de e-mails e aprovação pelo celular — sem abrir mão de controle humano nem de honestidade factual.**

[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![NATS JetStream](https://img.shields.io/badge/NATS-JetStream-27AAE1?logo=nats&logoColor=white)](https://docs.nats.io/nats-concepts/jetstream)
[![Telegram Bot API](https://img.shields.io/badge/Telegram-Bot%20API-26A5E4?logo=telegram&logoColor=white)](https://core.telegram.org/bots/api)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

---

## O Problema que Resolve

Procurar emprego na área de tecnologia costuma oscilar entre dois extremos ruins:

1. **Processo 100% manual:** exige checar dezenas de repositórios, portais e e-mails todos os dias, avaliar aderência técnica e redigir candidaturas personalizadas do zero.
2. **Automação cega ("easy apply" em massa):** dispara currículos genéricos para vagas incompatíveis, inventa skills ou polui o funil com oportunidades que violam restrições reais (localização, idioma, modelo de trabalho).

O **`job-autopilot`** resolve esse impasse com uma arquitetura **human-in-the-loop orientada a eventos**:

- **Triagem e descoberta contínuas (Fases 2 e 3 concluídas):** lê retornos de processos seletivos via IMAP IDLE e minera vagas compatíveis no GitHub BR, filtrando restrições inegociáveis e preparando currículo/rascunhos antes de incomodar o candidato.
- **Controle total no bolso via Telegram:** cada oportunidade ou resposta de recrutador gera ações curtas (`A1..An`) ou lotes (`L1..Ln`). Você inspeciona (`VER A1`), aprova em lote (`SIM A1 A2` / `SIM L1`) ou descarta (`PULAR ...`) direto do celular.
- **Honestidade factual e proteção do funil:** nenhuma vaga é gravada como candidatura ativa no `vagas.db` ou no grafo de currículo antes da sua confirmação explícita, e nenhum currículo inventa experiências não comprovadas.
- **Resiliência sem perder mensagens:** todo estado de fila, lote, digest e falha transita por **NATS JetStream** com *Key-Value Buckets*, *retries* com *backoff* exponencial e *Dead-Letter Queue* (`VAGAS_DLQ`).

---

## Arquitetura Geral

```mermaid
flowchart LR
    subgraph Sources["Fontes de Eventos (Fases 2 e 3)"]
        IMAP["Gmail IMAP IDLE (Fase 2)"]
        GH["Busca GitHub BR + Gates (Fase 3)"]
    end

    subgraph NATS["NATS JetStream (Docker)"]
        STREAM["Stream: VAGAS_EVENTS"]
        DLQ["Stream: VAGAS_DLQ (dlq.*)"]
        KV["KV Buckets: state | actions | batches | notif_buffer"]
    end

    subgraph Bridge["Telegram Bridge + Digest Scheduler"]
        BOT["Bot Polling & Command Router"]
        DIGEST["Digest Scheduler (13h-22h, cada 15 min)"]
    end

    subgraph Telegram["Telegram (2 Destinos)"]
        CHAT["Chat Privado de Comando"]
        CHAN["Canal de Notificacoes"]
    end

    subgraph Agent["Provedor Plugavel (AgentProvider)"]
        AGY["agy CLI (Local / Desktop)"]
        HTTP["HTTP API (Raspberry Pi / Home Lab)"]
    end

    subgraph Dispatch["Execucao Aprovada (Fase 4)"]
        OUT["Disparo SMTP / gh CLI"]
    end

    IMAP -->|vagas.notify.email| STREAM
    GH -->|vagas.job.discovered / vagas.notify.vaga| STREAM
    STREAM -->|ack/nak + backoff| BOT
    STREAM -->|max_deliver -> dlq.*| DLQ
    BOT <--> KV
    DIGEST <--> KV

    CHAT -->|comandos e linguagem natural| BOT
    BOT -->|respostas diretas| CHAT
    DIGEST -->|resumo em lote 13h-22h| CHAN

    BOT --> AGY
    BOT --> HTTP
    BOT -->|vagas.dispatch.requested| STREAM
    STREAM --> OUT
```

### Separação em 2 Destinos no Telegram

| Destino | Papel | Comportamento |
| :--- | :--- | :--- |
| **Chat Privado de Comando** | Canal síncrono de conversa e operação | Recebe comandos (`/status`, `/funil`, `SIM L1`, linguagem natural), aciona o `AgentProvider` e responde imediatamente com confirmação ou detalhes. |
| **Canal de Notificações** | Fluxo assíncrono de alertas e digests | Recebe resumos agrupados a cada **15 minutos** dentro da janela ativa (**13h–22h**). Eventos ocorridos fora da janela ficam retidos no bucket `vagas_notif_buffer` e são entregues no próximo ciclo ativo. |

---

## Comandos do Bot Telegram

| Comando / Padrão | Descrição |
| :--- | :--- |
| `/status` | Exibe saúde do sistema: conexão com NATS JetStream, tamanho dos streams (`VAGAS_EVENTS`, `VAGAS_DLQ`), pendências em fila e provedor ativo. |
| `/funil` | Consulta o resumo atualizado do funil de candidaturas (etapas e métricas recentes) sem alterar registros manualmente. |
| `/fila` | Lista as ações pendentes (`A1..An`) e os lotes disponíveis (`L1..Ln`) aguardando decisão do usuário. |
| `/atualizar` *(ou linguagem natural)* | Dispara análise, triagem (incluindo varredura do Gmail quando configurado) e drena imediatamente as notificações em buffer via `AgentProvider` / callbacks. |
| `/buscar` *(opcional: queries)* | Executa busca imediata nos repositórios GitHub BR (`backend-br/vagas`, `frontendbr/vagas`, `react-brasil/vagas`, `dotnetdevbr/vagas`), aplica gates determinísticos + match e enfileira oportunidades compatíveis (`A1..An`). |
| `/email [dias]` | Executa varredura imediata de e-mails no Gmail (`IMAP`) sob demanda (opcionalmente informando a janela em dias, ex.: `/email 7`), retornando resumo de processados, atualizações e lembretes (requer `GMAIL_USER` e `GMAIL_APP_PASSWORD`). |
| `/testar [A1]` *(ou `testar [A1]`)* | Envia um e-mail de teste com o PDF anexado para o seu próprio Gmail (sem contatar recrutadores, sem comentar no GitHub e sem gravar no `vagas.db`). Com `A1`, usa os dados e a prévia do comentário da ação `A1`. |
| `/erros` | Lista os itens encaminhados para a Dead-Letter Queue (`VAGAS_DLQ`) com motivo da falha, contagem de tentativas e ID de rastreamento. |
| `/reprocessar` | Reenfileira mensagens da `VAGAS_DLQ` de volta para o stream principal (`VAGAS_EVENTS`) para nova tentativa de processamento. |
| `/detalhes <A1>` *(ou `VER A1`)* | Mostra os detalhes completos da ação `A1`: empresa, vaga, score/matches/gaps, alertas, canal de envio, PDF renomeado selecionado, rascunho de e-mail ou comentário de ping no GitHub e botões inline (`Aprovar`, `Pular`, `🧪 Testar`). |
| `SIM A1 A2` | Aprova individualmente as ações `A1` e `A2` e executa o disparo real (`ApplicationDispatcher` via SMTP com PDF anexo, comentário no GitHub via `gh` e registro no `vagas.db` após confirmação). |
| `SIM L1` | Aprova e dispara todas as ações agrupadas no lote `L1` de uma só vez. |
| `SIM TODAS` | Aprova e dispara todas as ações pendentes da fila atual em lote. |
| `PULAR ...` | Descarta uma ou mais ações/lotes (ex.: `PULAR A3`, `PULAR L2`), marcando o estado no KV para não reaparecerem no próximo digest. |

---

## Quickstart

### 1. Pré-requisitos

- **Python 3.11+**
- **Docker** e **Docker Compose** (para o NATS JetStream)
- **Bot Token** criado no [@BotFather](https://t.me/BotFather)
- *(Opcional)* `uv` ou `mise` para gerenciamento do ambiente Python

### 2. Subir o NATS JetStream

```bash
docker compose up -d
# ou via Makefile:
make up-nats
```

O servidor ficará disponível na porta `4222` (cliente NATS) e `8222` (monitoramento HTTP `/healthz`, `/jsz`).

### 3. Instalar Dependências

Com **`uv`** (recomendado):

```bash
uv sync --extra dev
```

Ou com **`pip`**:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

### 4. Configurar Variáveis de Ambiente

Copie `.env.example` para `.env` (se ainda não existir, crie `.env` na raiz) e preencha:

- `TELEGRAM_BOT_TOKEN`: token do seu bot.
- `NATS_URL`: padrão `nats://127.0.0.1:4222`.
- `AGENT_PROVIDER`: `agy` (CLI local) ou `http` (API remota para Home Lab).
- `GMAIL_USER` e `GMAIL_APP_PASSWORD`: credenciais IMAP para o worker `IMAP IDLE` e comando `/email` (com fallback automático para o `.env` do `ORGANIZADOR_DIR`).

### 5. Descobrir os IDs do Chat Privado e do Canal (`--discover`)

Execute o modo de descoberta, envie uma mensagem no chat privado e poste uma mensagem no canal de notificações para capturar os `chat_id` exatos:

```bash
make discover
# ou diretamente:
PYTHONPATH=src python3 -m job_autopilot.bridge.bot --discover
```

Adicione `TELEGRAM_COMMAND_CHAT_ID` e `TELEGRAM_NOTIFY_CHANNEL_ID` ao `.env`.

### 6. Rodar Testes e Linter

```bash
make test
make lint
```

### 7. Rodar os Workers (Gmail `IMAP IDLE` + Busca GitHub BR) e Instalar Serviços (`systemd --user`)

Para testar ou executar manualmente o worker de triagem de e-mails (`job_autopilot.email.worker`) ou o pipeline de busca GitHub BR (`job_autopilot.jobs.pipeline`):

```bash
# Validação pontual de e-mails sem persistir alterações/publicar notificações:
make gmail-dry-run

# Daemon persistente via IMAP IDLE:
make run-gmail

# Busca pontual GitHub BR em modo dry-run (InMemoryEventBus):
make jobs-dry-run

# Busca pontual GitHub BR publicando no NATS JetStream:
make run-jobs

# Envio de teste do Dispatcher para o próprio Gmail (sem gravar no vagas.db):
make test-dispatch
```

Para manter o container NATS JetStream no Podman (`job-autopilot-nats.service`), o bot Telegram, o worker Gmail e o timer diário de busca (09h e 18h) rodando em segundo plano no boot mesmo após encerrar a sessão SSH/desktop:

```bash
./deploy/install_systemd.sh
systemctl --user enable --now podman.socket podman-restart.service job-autopilot-nats.service job-autopilot-bot.service job-autopilot-gmail.service job-autopilot-jobs.timer
loginctl enable-linger "$USER"
```

No Telegram, o comando `/email [dias]` permite disparar a triagem IMAP sob demanda para uma janela específica de dias, e os digests/buscas exibem as oportunidades em lotes de até 3 vagas formatadas em HTML.

#### Preparação de Currículo (PDF Renomeado), Canais e Ping no GitHub

Durante o pipeline de vagas (`job_autopilot.jobs.pipeline`):

1. **Gates determinísticos + `mem.py match`:** bloqueia vagas fora do Location Gate (presencial/híbrido semanal fora de Presidente Prudente), idioma falado eliminatório ou stack incompatível, exigindo `score >= MIN_MATCH_SCORE`.
2. **Detecção de canal de candidatura:** classifica a issue em `email_and_github_comment` (e-mail direto de recrutamento + ping na issue), `github_comment` (quando não há e-mail nem portal externo, gerando `github_comment_body` para aprovação) ou `manual_portal` (Gupy, InHire, etc. — registrada como `REMINDER_ONLY` sem envio automático).
3. **Seleção e renomeação do PDF:** para canais com envio/anexo, seleciona o currículo mais aderente em `CURRICULO_DIR` e copia para `data/cvs/` com nome limpo específico para a vaga (`Curriculo_Leonardo_Coradeli_<Empresa>.pdf`), exibindo o caminho e o anexo em `/detalhes <A1>` / `VER <A1>`.

---

## Decisões de Arquitetura

### Por que NATS JetStream com DLQ?

SQLite funciona muito bem como banco relacional de leitura/registro do funil, mas é uma escolha frágil como fila assíncrona distribuída (locks de escrita, ausência de *ack/nak* nativo, sem *deliver policies* nem *Key-Value* com TTL/revisão).

O **NATS JetStream** entrega, em um único binário leve (~20 MB em container Alpine):

- **Persistência durável** em disco (`VAGAS_EVENTS`) com *Explicit Ack* e retenção controlada.
- **Retry com backoff progressivo** (`30s`, `120s`, `300s`, `900s`, `1800s`) para falhas transitórias de rede, LLM ou API externa.
- **Dead-Letter Queue (`VAGAS_DLQ`)** automática ao esgotar tentativas, permitindo inspeção (`/erros`) e replay seguro (`/reprocessar`) sem perda silenciosa de oportunidades ou retornos.
- **KV Buckets nativos** (`vagas_state`, `vagas_actions`, `vagas_batches`, `vagas_notif_buffer`) mantendo o estado operacional desacoplado de arquivos locais ad-hoc.

### Por que Aprovação em Lote (`A1..An` e `L1..Ln`)?

Candidaturas reais exigem **julgamento rápido, não microgerenciamento exaustivo**. Em vez de interromper o usuário a cada vaga encontrada com dezenas de notificações avulsas:

- Notificações são consolidadas em **digests a cada 15 minutos** dentro da janela saudável (**13h–22h**).
- Cada item recebe um código curto (`A1`, `A2`...) e agrupamentos coerentes recebem um código de lote (`L1`, `L2`...).
- Pelo celular, uma única resposta (`SIM L1` ou `SIM A1 A3`) autoriza múltiplos envios com segurança, enquanto `VER A2` permite auditar detalhes antes de aprovar.

### Por que `AgentProvider` Desacoplado para Home Lab?

Em desenvolvimento ou uso diário no workstation, o agente pode rodar localmente via **`agy CLI`**. Porém, quando o bot opera 24/7 em um **Raspberry Pi / Home Lab** de baixo consumo, o CLI desktop pode não estar disponível na mesma máquina.

Abstrair a inteligência atrás de uma interface única (`AgentProvider`) permite alternar entre execução local (`agy CLI`) e uma **API HTTP plugável** apontando para outro nó da rede local ou túnel seguro — sem alterar uma linha do roteador Telegram nem dos consumidores NATS.

---

## Roadmap

- [x] **Fase 1 — Core Event-Driven & Ponte Telegram**
  - Barramento `EventBusProtocol` com `NatsJetStreamBus` (produção) e `InMemoryEventBus` (testes unitários).
  - Streams `VAGAS_EVENTS` + `VAGAS_DLQ`, buckets KV e política de backoff + replay.
  - Bot Telegram com 2 destinos (Chat Privado + Canal 13h–22h com digest a cada 15 min), comandos de fila/lote e `AgentProvider` plugável (`agy CLI` / `HTTP API`).
  - Empacotamento com Docker Compose, Makefile e serviço `systemd --user`.
- [x] **Fase 2 — Gmail IMAP IDLE**
  - Worker persistente `IMAP IDLE` (`job_autopilot.email.worker`) para detectar respostas de recrutadores, convites de entrevista e negativas em tempo real, com varredura de catch-up no startup, publicação de eventos em `vagas.notify.*` e suporte a `--once --dry-run`.
  - Integração com o bot Telegram via `/email` e `/atualizar`, além da unit `deploy/systemd/job-autopilot-gmail.service` e targets `make run-gmail` / `make gmail-dry-run`.
- [x] **Fase 3 — Busca GitHub BR + Gates Determinísticos**
  - Cliente Bun `GitHubBrClient` + pipeline `JobsPipeline` (`job_autopilot.jobs.pipeline`) para coletar vagas de `backend-br/vagas`, `frontendbr/vagas`, `react-brasil/vagas` e `dotnetdevbr/vagas` com deduplicação contra `seen_jobs.json` e ações no NATS.
  - Aplicação automática de *gates* determinísticos (localização, idioma, CNH e alertas de stack), match via `mem.py match --json`, seleção e renomeação do PDF do currículo em `data/cvs/` e geração de rascunhos para e-mail ou ping/comentário no GitHub (`github_comment`).
  - Integração com `/buscar`, `/detalhes` (`VER A1`), timer `systemd --user` (`09:00` e `18:00`) e targets `make run-jobs` / `make jobs-dry-run`.
- [x] **Fase 4 — Disparo Automatizado (`SMTP` / `gh`)**
  - `ApplicationDispatcher` (`job_autopilot.dispatch.dispatcher`) integrado ao `CommandRouter` e ao bot Telegram (`SIM` / botões inline e `/testar [A1]`) para envio real via SMTP com currículo PDF em anexo, comentário/ping na issue via `gh` CLI e registro no `vagas.db` somente após confirmação bem-sucedida, além de target `make test-dispatch`.

---

## Licença

Distribuído sob a licença **MIT**. Veja [LICENSE](LICENSE) para mais detalhes.
