"""Roteador de comandos, callbacks inline e conversas com o agente via Telegram."""

from __future__ import annotations

import asyncio
import inspect
import re
import unicodedata
from datetime import datetime
from typing import Any, Awaitable, Callable, Optional, Sequence
from zoneinfo import ZoneInfo

from job_autopilot.agent.provider import AgentProvider
from job_autopilot.bridge.digest import _extract_batch_id, format_digest
from job_autopilot.bridge.telegram_api import TelegramClient
from job_autopilot.config import Settings
from job_autopilot.messaging import BaseEventBus, PendingAction

_NATURAL_REFRESH_PHRASES = frozenset(
    {
        "me da atualizacoes",
        "me traz atualizacoes",
        "atualizacoes",
        "tem novidades",
        "checa atualizacoes",
        "atualiza ai",
        "atualiza",
    }
)

_ACTIVE_QUEUE_STATUSES = ("PENDING_APPROVAL", "REMINDER_ONLY")


def _normalize_phrase(text: str) -> str:
    decomposed = unicodedata.normalize("NFKD", text.strip().lower())
    without_accents = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    cleaned = re.sub(r"[^\w\s]", " ", without_accents)
    return re.sub(r"\s+", " ", cleaned).strip()


async def _maybe_await(fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    result = fn(*args, **kwargs)
    if inspect.isawaitable(result):
        return await result
    return result


def _extract_kv_str(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, str):
        stripped = value.strip()
        return stripped or None
    if isinstance(value, dict):
        for key in ("conversation_id", "value", "id"):
            raw = value.get(key)
            if raw:
                return str(raw).strip()
        return None
    return str(value).strip() or None


def _get_field(obj: Any, *names: str, default: Any = "") -> Any:
    for name in names:
        if isinstance(obj, dict):
            if name in obj and obj[name] not in (None, ""):
                return obj[name]
        else:
            val = getattr(obj, name, None)
            if val not in (None, ""):
                return val
    return default


def _format_action_line(action: Any) -> str:
    sid = _get_field(action, "short_id", "id", default="?")
    status = _get_field(action, "status", default="?")
    title = _get_field(action, "title", "role", "job_title", default="Sem título")
    company = _get_field(action, "company", "company_name", default="")
    score = _get_field(action, "score", "match_score", default=None)
    parts = [f"[{sid}] {title}"]
    if company:
        parts.append(f"@ {company}")
    if score is not None:
        parts.append(f"(score {score})")
    parts.append(f"— {status}")
    return " ".join(parts)


def _format_action_details(action: Any) -> str:
    sid = _get_field(action, "short_id", "id", default="?")
    status = _get_field(action, "status", default="?")
    title = _get_field(action, "title", "role", "job_title", default="Sem título")
    company = _get_field(action, "company", "company_name", default="")
    source = _get_field(action, "source", default="")
    channel = _get_field(action, "channel", default="")
    target = _get_field(action, "target", default="")
    location = _get_field(action, "location", "modality", default="")
    salary = _get_field(action, "salary", default="")
    score = _get_field(action, "score", "match_score", default=None)
    batch_id = _get_field(action, "batch_id", default=None)
    url = _get_field(action, "url", "job_url", "link", default="")
    matches = _get_field(action, "matches", default=None)
    gaps = _get_field(action, "gaps", default=None)
    alerts = _get_field(action, "alerts", default=None)
    cv_path = _get_field(action, "cv_path", default="")
    draft_subject = _get_field(action, "draft_subject", default="")
    draft_body = _get_field(action, "draft_body", default="")
    summary = _get_field(action, "summary", "description", "details", "reason", default="")
    error_msg = _get_field(action, "error_msg", "error", default="")
    created_at = _get_field(action, "created_at", default="")
    payload = _get_field(action, "payload", default=None)

    lines = [f"Ação {sid} ({status})"]
    lines.append(f"Título: {title}")
    if company:
        lines.append(f"Empresa: {company}")
    if source or channel:
        lines.append(f"Origem/Canal: {' / '.join(p for p in (source, channel) if p)}")
    if target:
        lines.append(f"Destino: {target}")
    if location:
        lines.append(f"Local/Modelo: {location}")
    if salary:
        lines.append(f"Faixa: {salary}")
    if score is not None:
        lines.append(f"Score: {score}")
    if batch_id:
        lines.append(f"Lote: {batch_id}")
    if url:
        lines.append(f"Link: {url}")
    if matches:
        lines.append(f"Matches: {', '.join(str(m) for m in matches)}")
    if gaps:
        lines.append(f"Gaps: {', '.join(str(g) for g in gaps)}")
    if alerts:
        lines.append(f"Alertas: {', '.join(str(a) for a in alerts)}")
    if cv_path:
        lines.append(f"Currículo: {cv_path}")
    if draft_subject:
        lines.append(f"Assunto: {draft_subject}")
    if draft_body:
        lines.append("")
        lines.append(f"Rascunho:\n{draft_body.strip()}")
    if summary:
        lines.append("")
        lines.append(str(summary).strip())
    if isinstance(payload, dict) and payload:
        for key in ("vaga_url", "url", "company", "empresa", "observacoes", "notes", "fit"):
            if key in payload and payload[key]:
                val = str(payload[key]).strip()
                if val and val not in (url, company, summary):
                    lines.append(f"{key}: {val}")
    if error_msg:
        lines.append(f"Erro anterior: {error_msg}")
    if created_at:
        lines.append(f"Criada em: {created_at}")

    return "\n".join(lines).strip()


class CommandRouter:
    """Roteia comandos, aprovações (`SIM`/`PULAR`/`VER`), callbacks e texto livre para o agente."""

    def __init__(
        self,
        bus: BaseEventBus,
        settings: Settings,
        agent: AgentProvider,
        tg: Optional[TelegramClient] = None,
        dispatch_callback: Optional[Callable[[PendingAction], Awaitable[Any] | Any]] = None,
        refresh_callbacks: Optional[Sequence[Callable[[], Awaitable[Any] | Any]]] = None,
        email_refresh_callback: Optional[Callable[[], Awaitable[Any] | Any]] = None,
    ) -> None:
        self.bus = bus
        self.settings = settings
        self.agent = agent
        self.tg = tg
        self.dispatch_callback = dispatch_callback
        self.refresh_callbacks = list(refresh_callbacks or [])
        self.email_refresh_callback = email_refresh_callback

    def is_allowed(self, chat_id: str | int) -> bool:
        """Allowlist estrita baseada em `settings.telegram_chat_id`."""
        allowed = str(self.settings.telegram_chat_id or "").strip()
        if not allowed:
            return False
        return str(chat_id).strip() == allowed

    def _help_text(self) -> str:
        return "\n".join(
            [
                "Comandos disponíveis:",
                "/status — Status do barramento NATS, provedor e janela de notificação",
                "/funil [STATUS] — Consulta o funil no vagas.db (via mem.py)",
                "/fila — Lista ações pendentes agrupadas por lote",
                "/atualizar — Verifica novidades agora e drena notificações (ignora silêncio)",
                "/email — varredura imediata de e-mails no Gmail",
                "/erros — Lista itens na Dead-Letter Queue (DLQ)",
                "/reprocessar [id|todos] — Reprocessa mensagens da DLQ",
                "",
                "Ações em lote ou individuais:",
                "VER <A1> — Ver detalhes completos e botões inline",
                "SIM <A1|A1 A2|L1|TODAS> — Aprovar/disparar ação(ões)",
                "PULAR <A1|A1 A2|L1|TODAS> — Pular ação(ões)",
                "",
                "Qualquer outra mensagem é encaminhada ao agente conectado.",
            ]
        )

    async def _handle_status(self) -> str:
        stats = await self.bus.get_stats()
        last_flush = _extract_kv_str(
            await self.bus.kv_get("vagas_state", "last_flush_at")
        )
        lines = [
            "Status do Job Autopilot:",
            f"- Provedor: {self.settings.agent_provider}",
            f"- Janela de notificação: {self.settings.notify_window_start}-{self.settings.notify_window_end} ({self.settings.notify_tz})",
            f"- Limite diário de envios: {self.settings.max_applications_per_day}",
            f"- Último flush: {last_flush or 'nunca'}",
        ]
        if isinstance(stats, dict) and stats:
            lines.append("- Barramento NATS:")
            for key, value in stats.items():
                lines.append(f"  * {key}: {value}")
        return "\n".join(lines)

    async def _handle_funil(self, status_filter: Optional[str]) -> str:
        cmd = ["python3", "mem.py", "funnel"]
        if status_filter:
            cmd.extend(["--status", status_filter.strip().upper()])

        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=str(self.settings.organizador_dir),
            )
        except FileNotFoundError:
            return "Não foi possível executar `python3 mem.py funnel`."
        except OSError as exc:
            return f"Erro ao abrir diretório do organizador: {exc}"

        try:
            stdout_b, stderr_b = await asyncio.wait_for(proc.communicate(), timeout=20)
        except asyncio.TimeoutError:
            try:
                proc.kill()
                await proc.wait()
            except ProcessLookupError:
                pass
            return "Timeout executando `python3 mem.py funnel`."

        out = stdout_b.decode("utf-8", errors="replace").strip()
        err = stderr_b.decode("utf-8", errors="replace").strip()
        if proc.returncode != 0:
            return f"Erro ao consultar funil: {err or out or f'exit {proc.returncode}'}"
        return out or "Funil vazio."

    async def _handle_fila(self) -> str:
        actions = await self.bus.list_actions(statuses=list(_ACTIVE_QUEUE_STATUSES))
        if not actions:
            return "Fila vazia. Nenhuma ação pendente de aprovação ou lembrete."

        grouped: dict[str, list[Any]] = {}
        for action in actions:
            batch_key = _get_field(action, "batch_id", default="") or "Sem lote"
            grouped.setdefault(str(batch_key), []).append(action)

        lines = [f"Fila pendente ({len(actions)}):"]
        for batch_key, items in grouped.items():
            lines.append("")
            lines.append(f"Lote {batch_key}:" if batch_key != "Sem lote" else "Sem lote:")
            for item in items:
                lines.append(f"  {_format_action_line(item)}")
        return "\n".join(lines)

    async def _handle_erros(self) -> str:
        dlq_items = await self.bus.list_dlq()
        if not dlq_items:
            return "Nenhum erro na DLQ."

        lines = [f"Itens na DLQ ({len(dlq_items)}):"]
        for idx, item in enumerate(dlq_items, start=1):
            item_id = _get_field(item, "event_id", "id", "seq", "msg_id", default=str(idx))
            subj = _get_field(item, "original_subject", "subject", default="?")
            err = _get_field(
                item, "last_error", "error", "error_msg", default="erro desconhecido"
            )
            attempts = _get_field(item, "attempts", default=1)
            lines.append(
                f"- [E{idx} | {item_id[:8]}] {subj} (tentativas={attempts}): {err}"
            )
        return "\n".join(lines)

    async def _handle_reprocessar(self, target: Optional[str]) -> str:
        effective_target = (target or "todos").strip() or "todos"
        result = await self.bus.replay_dlq(effective_target)
        if isinstance(result, int):
            return f"Reprocessamento DLQ ({effective_target}): {result} item(ns) reprocessado(s)."
        if isinstance(result, dict):
            summary = ", ".join(f"{k}={v}" for k, v in result.items())
            return f"Reprocessamento DLQ ({effective_target}): {summary}"
        if isinstance(result, list):
            return f"Reprocessamento DLQ ({effective_target}): {len(result)} item(ns) reprocessado(s)."
        return f"Reprocessamento DLQ ({effective_target}): {result}"

    async def _handle_email(self) -> str:
        if self.email_refresh_callback is None:
            return (
                "Triagem de e-mail sob demanda não configurada "
                "(GMAIL_USER / GMAIL_APP_PASSWORD ausentes)."
            )

        try:
            result = await _maybe_await(self.email_refresh_callback)
        except Exception as exc:
            return f"Erro ao executar triagem de e-mail: {exc}"

        if isinstance(result, dict):
            processed = result.get(
                "processed",
                result.get("processados", result.get("emails_processed", result.get("scanned", 0))),
            )
            updates = result.get(
                "updates",
                result.get(
                    "atualizacoes",
                    result.get(
                        "status_updates",
                        result.get("status_updated", result.get("db_updates", 0)),
                    ),
                ),
            )
            reminders = result.get(
                "reminders",
                result.get(
                    "lembretes",
                    result.get(
                        "actions_created",
                        result.get("action_required", result.get("notifications", 0)),
                    ),
                ),
            )
            return (
                "Triagem de e-mail concluída: "
                f"processados={processed}, atualizações={updates}, lembretes={reminders}"
            )
        if isinstance(result, str) and result.strip():
            return result.strip()
        if result is None:
            return "Triagem de e-mail concluída."
        return f"Triagem de e-mail concluída: {result}"

    async def _handle_atualizar(self) -> str:
        refresh_errors: list[str] = []
        for cb in self.refresh_callbacks:
            try:
                await _maybe_await(cb)
            except Exception as exc:
                refresh_errors.append(str(exc))

        buffered = await self.bus.list_buffered_notifications()
        if not buffered:
            if refresh_errors:
                return (
                    "Nenhuma novidade no momento.\n"
                    f"Avisos na atualização: {'; '.join(refresh_errors)}"
                )
            return "Nenhuma novidade no momento."

        action_ids = list(
            dict.fromkeys(
                item.action_short_id.strip()
                for item in buffered
                if item.action_short_id and item.action_short_id.strip()
            )
        )
        batch_id: Optional[str] = None
        if action_ids:
            batch_id = _extract_batch_id(await self.bus.create_batch(action_ids))

        digest_text = format_digest(buffered, batch_id=batch_id)
        await self.bus.remove_buffered_notifications([item.id for item in buffered])
        now_tz = datetime.now(ZoneInfo(self.settings.notify_tz)).isoformat()
        await self.bus.kv_put("vagas_state", "last_flush_at", now_tz)

        if refresh_errors:
            digest_text = (
                f"{digest_text}\n\nAvisos na atualização: {'; '.join(refresh_errors)}"
            )
        return digest_text

    async def _resolve_targets(self, raw_args: str) -> list[PendingAction]:
        tokens = [
            tok.strip().upper()
            for tok in re.split(r"[\s,]+", raw_args.strip())
            if tok.strip()
        ]
        if not tokens:
            return []

        if "TODAS" in tokens or "ALL" in tokens:
            return list(await self.bus.list_actions(statuses=list(_ACTIVE_QUEUE_STATUSES)))

        resolved: list[PendingAction] = []
        seen_short_ids: set[str] = set()

        for tok in tokens:
            if re.fullmatch(r"L\d+", tok):
                batch_actions = await self.bus.list_actions(
                    statuses=list(_ACTIVE_QUEUE_STATUSES), batch_id=tok
                )
                for action in batch_actions:
                    sid = str(_get_field(action, "short_id", default="")).upper()
                    if sid and sid not in seen_short_ids:
                        seen_short_ids.add(sid)
                        resolved.append(action)
                continue

            action = await self.bus.get_action(tok)
            if action is not None:
                sid = str(_get_field(action, "short_id", default=tok)).upper()
                if sid not in seen_short_ids:
                    seen_short_ids.add(sid)
                    resolved.append(action)

        return resolved

    async def _approve_action(self, action: PendingAction) -> str:
        sid = str(_get_field(action, "short_id", default="")).strip()
        if self.dispatch_callback is not None:
            try:
                res = await _maybe_await(self.dispatch_callback, action)
                detail = f" ({res})" if isinstance(res, str) and res.strip() else ""
                return f"- {sid}: despachada{detail}"
            except Exception as exc:
                await self.bus.update_action_status(sid, "FAILED", error_msg=str(exc))
                return f"- {sid}: erro ao despachar ({exc})"

        await self.bus.update_action_status(sid, "APPROVED")
        await self.bus.publish(
            "vagas.dispatch.requested",
            {
                "action_short_id": sid,
                "batch_id": _get_field(action, "batch_id", default=None),
            },
        )
        return f"- {sid}: aprovada e enviada para fila de disparo"

    async def _handle_sim(self, raw_args: str) -> str:
        if not raw_args.strip():
            return "Informe o alvo: ex. SIM A1, SIM A1 A2, SIM L1 ou SIM TODAS."

        targets = await self._resolve_targets(raw_args)
        if not targets:
            return f"Nenhuma ação encontrada para: {raw_args.strip()}"

        results: list[str] = []
        for action in targets:
            results.append(await self._approve_action(action))
        return "Resultado:\n" + "\n".join(results)

    async def _handle_pular(self, raw_args: str) -> str:
        if not raw_args.strip():
            return "Informe o alvo: ex. PULAR A1, PULAR A1 A2, PULAR L1 ou PULAR TODAS."

        targets = await self._resolve_targets(raw_args)
        if not targets:
            return f"Nenhuma ação encontrada para: {raw_args.strip()}"

        skipped_ids: list[str] = []
        for action in targets:
            sid = str(_get_field(action, "short_id", default="")).strip()
            await self.bus.update_action_status(sid, "SKIPPED")
            skipped_ids.append(sid)
        return f"Ações puladas (SKIPPED): {', '.join(skipped_ids)}"

    async def _handle_ver(
        self, short_id: str
    ) -> tuple[str, Optional[dict[str, Any]]]:
        sid = short_id.strip().upper()
        action = await self.bus.get_action(sid)
        if action is None:
            return (f"Ação {sid} não encontrada.", None)

        details = _format_action_details(action)
        markup = {
            "inline_keyboard": [
                [
                    {"text": f"Aprovar {sid}", "callback_data": f"approve:{sid}"},
                    {"text": f"Pular {sid}", "callback_data": f"skip:{sid}"},
                ]
            ]
        }
        return (details, markup)

    async def _handle_agent_chat(self, prompt: str) -> str:
        conv_id = _extract_kv_str(
            await self.bus.kv_get("vagas_state", "bridge_conversation_id")
        ) or (self.settings.bridge_conversation_id or None)

        reply = await self.agent.ask(prompt, conversation_id=conv_id)
        if reply.conversation_id:
            await self.bus.kv_put(
                "vagas_state", "bridge_conversation_id", reply.conversation_id
            )

        if reply.error and not reply.text:
            return f"Erro ao consultar agente: {reply.error}"
        if reply.error and reply.text:
            return f"{reply.text}\n\n[Aviso do provedor: {reply.error}]"
        return reply.text or "(Agente retornou resposta vazia)"

    async def handle_message(
        self, chat_id: str | int, text: str
    ) -> tuple[str, Optional[dict[str, Any]]]:
        """Processa mensagem recebida do Telegram e retorna `(texto, reply_markup)`."""
        if not self.is_allowed(chat_id):
            return ("", None)

        raw = (text or "").strip()
        if not raw:
            return (self._help_text(), None)

        lower = raw.lower()
        normalized = _normalize_phrase(raw)

        if lower in {"/start", "/ajuda", "/help"}:
            return (self._help_text(), None)
        if lower == "/status":
            return (await self._handle_status(), None)
        if lower == "/fila":
            return (await self._handle_fila(), None)
        if lower == "/erros":
            return (await self._handle_erros(), None)
        if lower == "/email":
            return (await self._handle_email(), None)
        if lower == "/atualizar" or normalized in _NATURAL_REFRESH_PHRASES:
            return (await self._handle_atualizar(), None)

        funil_match = re.match(r"^/funil(?:\s+(.+))?$", raw, flags=re.IGNORECASE)
        if funil_match:
            return (await self._handle_funil(funil_match.group(1)), None)

        reproc_match = re.match(r"^/reprocessar(?:\s+(.+))?$", raw, flags=re.IGNORECASE)
        if reproc_match:
            return (await self._handle_reprocessar(reproc_match.group(1)), None)

        ver_match = re.match(r"^ver\s+([A-Za-z0-9_-]+)$", raw, flags=re.IGNORECASE)
        if ver_match:
            return await self._handle_ver(ver_match.group(1))

        pular_match = re.match(r"^pular(?:\s+(.*))?$", raw, flags=re.IGNORECASE)
        if pular_match:
            return (await self._handle_pular(pular_match.group(1) or ""), None)

        sim_match = re.match(r"^sim(?:\s+(.*))?$", raw, flags=re.IGNORECASE)
        if sim_match:
            return (await self._handle_sim(sim_match.group(1) or ""), None)

        return (await self._handle_agent_chat(raw), None)

    async def handle_callback(
        self, chat_id: str | int, data: str
    ) -> tuple[str, str]:
        """Processa callback_query (`view:A1`, `skip:A1`, `approve:A1`) -> `(toast, mensagem)`."""
        if not self.is_allowed(chat_id):
            return ("", "")

        op, sep, raw_target = (data or "").partition(":")
        op = op.strip().lower()
        target = raw_target.strip().upper()
        if not sep or not target:
            return ("Callback inválido", f"Dados de callback inválidos: {data!r}")

        if op == "view":
            action = await self.bus.get_action(target)
            if action is None:
                return (f"{target} não encontrada", f"Ação {target} não encontrada.")
            return (f"Detalhes {target}", _format_action_details(action))

        if op == "skip":
            action = await self.bus.get_action(target)
            if action is None:
                return (f"{target} não encontrada", f"Ação {target} não encontrada.")
            await self.bus.update_action_status(target, "SKIPPED")
            return (f"{target} pulada", f"Ação {target} marcada como SKIPPED.")

        if op == "approve":
            action = await self.bus.get_action(target)
            if action is None:
                return (f"{target} não encontrada", f"Ação {target} não encontrada.")
            summary = await self._approve_action(action)
            return (f"{target} processada", summary)

        return ("Ação desconhecida", f"Callback não suportado: {data}")
