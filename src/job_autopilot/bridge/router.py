"""Roteador de comandos, callbacks inline e conversas com o agente via Telegram."""

from __future__ import annotations

import asyncio
import inspect
import re
import unicodedata
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

from job_autopilot.agent.provider import AgentProvider
from job_autopilot.bridge.digest import _extract_batch_id, format_digest
from job_autopilot.bridge.formatting import (
    clean_job_title,
    code,
    esc,
    link,
    markdown_to_telegram_html,
    natural_id_key,
    quote,
    quote_plain,
    score_badge,
)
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

_STATUS_LABELS: dict[str, str] = {
    "PENDING_APPROVAL": "🟡 Aguardando",
    "REMINDER_ONLY": "🔔 Lembrete",
    "APPROVED": "✅ Aprovada",
    "SKIPPED": "⏭ Pulada",
}

_CHANNEL_SHORT: dict[str, str] = {
    "email_and_github_comment": "✉️ E-mail + Ping",
    "github_comment": "💬 GitHub",
    "manual_portal": "🌐 Portal",
    "email": "✉️ E-mail",
}

_FUNNEL_STATUS_ICONS: dict[str, str] = {
    "PROPOSTA": "🟢",
    "ENTREVISTA": "🟣",
    "EM_ANALISE": "🟡",
    "INSCRITO": "🔵",
    "REJEITADO": "🔴",
    "ENCERRADA": "⚫",
    "DESCARTADA": "⚪",
}

_FUNNEL_LINE_RE = re.compile(
    r"^#(\d+)\s+\[([^\]]+)\]\s+(.+?)\s+—\s+(.+)\s+\(([^()|]+)\s+\|\s+(.+)\)$"
)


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


def _extract_kv_str(value: Any) -> str | None:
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
    sid = str(_get_field(action, "short_id", "id", default="?")).strip()
    status = str(_get_field(action, "status", default="?")).strip()
    title = str(_get_field(action, "title", "role", "job_title", default="Sem título")).strip()
    company = str(_get_field(action, "company", "company_name", default="")).strip()
    raw_score = _get_field(action, "score", "match_score", default=None)
    channel = str(_get_field(action, "channel", default="")).strip()
    url = str(_get_field(action, "url", "job_url", "link", default="")).strip()

    score_val: float | None = None
    if raw_score is not None:
        try:
            score_val = float(raw_score)
        except (TypeError, ValueError):
            score_val = None

    badge = score_badge(score_val)
    line1_parts = [
        f"🔹 <b>[{esc(sid)}]</b> <b>{esc(company)}</b>"
        if company
        else f"🔹 <b>[{esc(sid)}]</b>"
    ]
    if badge:
        line1_parts.append(badge)
    line1 = " · ".join(line1_parts)

    line2 = f"<i>{esc(clean_job_title(title, company))}</i>"

    channel_label = _CHANNEL_SHORT.get(channel, esc(channel)) if channel else ""
    status_label = _STATUS_LABELS.get(status, esc(status))
    line3_parts = [part for part in (channel_label, status_label) if part]
    if url.startswith(("http://", "https://")):
        line3_parts.append(link(url, "Abrir"))
    line3 = " · ".join(line3_parts)

    return f"{line1}\n{line2}\n{line3}"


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
    cv_attachment_name = _get_field(action, "cv_attachment_name", default="")
    draft_subject = _get_field(action, "draft_subject", default="")
    draft_body = _get_field(action, "draft_body", default="")
    github_comment_body = _get_field(action, "github_comment_body", default="")
    summary = _get_field(action, "summary", "description", "details", "reason", default="")
    error_msg = _get_field(action, "error_msg", "error", default="")
    created_at = _get_field(action, "created_at", default="")
    payload = _get_field(action, "payload", default=None)

    lines = [f"<b>🔎 Ação {esc(str(sid))}</b> (<i>{esc(str(status))}</i>)"]
    lines.append(f"📌 <b>{esc(str(title))}</b>")
    if company:
        lines.append(f"🏢 <b>Empresa:</b> {esc(str(company))}")
    if source or channel:
        origin = " / ".join(str(p) for p in (source, channel) if p)
        lines.append(f"📡 <b>Origem/Canal:</b> {esc(origin)}")
    if target:
        raw_target = str(target).strip()
        if raw_target.startswith(("http://", "https://")):
            lines.append(f"🎯 <b>Destino:</b> {link(raw_target, raw_target)}")
        elif "@" in raw_target:
            lines.append(f"🎯 <b>Destino:</b> {code(raw_target)}")
        else:
            lines.append(f"🎯 <b>Destino:</b> {esc(raw_target)}")
    if location:
        lines.append(f"📍 <b>Local/Modelo:</b> <i>{esc(str(location))}</i>")
    if salary:
        lines.append(f"💰 <b>Faixa:</b> {esc(str(salary))}")
    if score is not None:
        lines.append(f"📊 <b>Score:</b> <b>{esc(str(score))}</b>")
    if batch_id:
        lines.append(f"📦 <b>Lote:</b> {code(str(batch_id))}")
    if url:
        raw_url = str(url).strip()
        if raw_url.startswith(("http://", "https://")):
            lines.append(f"🔗 {link(raw_url, 'Abrir vaga')}")
        else:
            lines.append(f"🔗 <b>Link:</b> {esc(raw_url)}")
    if matches:
        lines.append(f"✅ <b>Matches:</b> {esc(', '.join(str(m) for m in matches))}")
    if gaps:
        lines.append(f"⚠️ <b>Gaps:</b> {esc(', '.join(str(g) for g in gaps))}")
    if alerts:
        lines.append(f"🚨 <b>Alertas:</b> {esc(', '.join(str(a) for a in alerts))}")
    if cv_path:
        lines.append(f"📄 <b>Currículo:</b> {code(str(cv_path))}")
    if cv_attachment_name:
        lines.append(f"📎 {code(f'PDF anexo: {cv_attachment_name}')}")
    if draft_subject:
        lines.append(f"✉️ <b>Assunto:</b> {esc(str(draft_subject))}")
    if draft_body:
        lines.append("")
        lines.append(
            f"<b>📝 Rascunho:</b>\n{quote_plain(str(draft_body).strip(), expandable=True)}"
        )
    if github_comment_body:
        lines.append("")
        lines.append(
            f"<b>💬 Comentário GitHub (ping):</b>\n"
            f"{quote_plain(str(github_comment_body).strip(), expandable=True)}"
        )
    if summary:
        lines.append("")
        lines.append(esc(str(summary).strip()))
    if isinstance(payload, dict) and payload:
        for key in ("vaga_url", "url", "company", "empresa", "observacoes", "notes", "fit"):
            if payload.get(key):
                val = str(payload[key]).strip()
                if val and val not in (url, company, summary):
                    lines.append(f"<b>{esc(key)}:</b> {esc(val)}")
    if error_msg:
        lines.append(f"<b>❌ Erro anterior:</b> {esc(str(error_msg))}")
    if created_at:
        lines.append(f"🕒 <b>Criada em:</b> <i>{esc(str(created_at))}</i>")

    return "\n".join(lines).strip()


class CommandRouter:
    """Roteia comandos, aprovações (`SIM`/`PULAR`/`VER`), callbacks e texto livre para o agente."""

    def __init__(
        self,
        bus: BaseEventBus,
        settings: Settings,
        agent: AgentProvider,
        tg: TelegramClient | None = None,
        dispatch_callback: Callable[[PendingAction], Awaitable[Any] | Any] | None = None,
        test_dispatch_callback: Callable[[PendingAction | None], Awaitable[Any] | Any]
        | None = None,
        refresh_callbacks: Sequence[Callable[[], Awaitable[Any] | Any]] | None = None,
        email_refresh_callback: Callable[..., Awaitable[Any] | Any] | None = None,
        jobs_refresh_callback: Callable[[], Awaitable[Any] | Any] | None = None,
    ) -> None:
        self.bus = bus
        self.settings = settings
        self.agent = agent
        self.tg = tg
        self.dispatch_callback = dispatch_callback
        self.test_dispatch_callback = test_dispatch_callback
        self.refresh_callbacks = list(refresh_callbacks or [])
        self.email_refresh_callback = email_refresh_callback
        self.jobs_refresh_callback = jobs_refresh_callback

    def is_allowed(self, chat_id: str | int) -> bool:
        """Allowlist estrita baseada em `settings.telegram_chat_id`."""
        allowed = str(self.settings.telegram_chat_id or "").strip()
        if not allowed:
            return False
        return str(chat_id).strip() == allowed

    def _help_text(self) -> str:
        return (
            "<b>🤖 Comandos disponíveis</b>\n\n"
            "<b>📊 Monitoramento e Diagnóstico</b>\n"
            "• <code>/status</code> — Status do sistema, provedor e janela de notificação\n"
            "• <code>/detalhes</code> — Diagnóstico detalhado (ações, Gmail, offset, DLQ)\n"
            "• <code>/funil</code> [STATUS] — Consulta o funil no vagas.db (via mem.py)\n\n"
            "<b>🔍 Busca, E-mail e Fila</b>\n"
            "• <code>/buscar</code> — Busca vagas diretas no GitHub BR\n"
            "• <code>/email</code> [dias] — Varredura imediata de e-mails no Gmail\n"
            "• <code>/testar [A1]</code> — envia e-mail de teste com PDF para você\n"
            "• <code>/fila</code> — Lista ações pendentes agrupadas por lote\n"
            "• <code>/atualizar</code> — Verifica novidades agora e drena notificações (ignora silêncio)\n\n"
            "<b>🛠 Manutenção (DLQ)</b>\n"
            "• <code>/erros</code> — Lista itens na Dead-Letter Queue (DLQ)\n"
            "• <code>/reprocessar</code> [id|todos] — Reprocessa mensagens da DLQ\n\n"
            "<b>⚡ Ações em lote ou individuais</b>\n"
            "• <code>VER A1</code> — Ver detalhes completos e botões inline\n"
            "• <code>SIM L1</code> (ou <code>SIM A1</code>, <code>SIM A1 A2</code>, <code>SIM TODAS</code>) — Aprovar/disparar ação(ões)\n"
            "• <code>PULAR L1</code> (ou <code>PULAR A1</code>, <code>PULAR A1 A2</code>, <code>PULAR TODAS</code>) — Pular ação(ões)\n\n"
            f"{quote_plain('Qualquer outra mensagem vai direto para o agy no projeto.')}"
        )

    async def _handle_status(self) -> str:
        stats = await self.bus.get_stats()
        stats_dict = stats if isinstance(stats, dict) else {}
        last_flush = _extract_kv_str(stats_dict.get("last_flush_at"))
        if not last_flush:
            last_flush = _extract_kv_str(
                await self.bus.kv_get("vagas_state", "last_flush_at")
            )

        pending_actions = stats_dict.get("pending_actions", 0)
        batches_total = stats_dict.get("batches_total", 0)
        buffered_notifications = stats_dict.get("buffered_notifications", 0)
        seen_emails_count = stats_dict.get("seen_emails_count", 0)
        dlq_count = stats_dict.get("dlq_count", 0)

        window = (
            f"{self.settings.notify_window_start}-{self.settings.notify_window_end} "
            f"({self.settings.notify_tz})"
        )
        lines = [
            "<b>📊 Status do Job Autopilot:</b>",
            f"• <b>Provedor ativo:</b> {code(str(self.settings.agent_provider))}",
            f"• <b>Janela:</b> <i>{esc(window)}</i>",
            f"• <b>Limite diário:</b> <b>{esc(str(self.settings.max_applications_per_day))}</b>",
            f"• <b>Último flush:</b> <b>{esc(last_flush or 'nunca')}</b>",
            f"• <b>Ações pendentes: {esc(str(pending_actions))}</b>",
            f"• <b>Lotes:</b> <b>{esc(str(batches_total))}</b>",
            f"• <b>Buffer de notificações:</b> <b>{esc(str(buffered_notifications))}</b>",
            f"• <b>E-mails já triados: {esc(str(seen_emails_count))}</b>",
            f"• <b>Erros na DLQ:</b> <b>{esc(str(dlq_count))}</b>",
            "",
            f"Use {code('/detalhes')} para ver diagnósticos detalhados.",
        ]
        return "\n".join(lines)

    async def _handle_detalhes(self) -> str:
        stats = await self.bus.get_stats()
        stats_dict = stats if isinstance(stats, dict) else {}

        actions_by_status = stats_dict.get("actions_by_status") or {}
        gmail_last_uids = stats_dict.get("gmail_last_uids") or {}
        telegram_offset = _extract_kv_str(stats_dict.get("telegram_update_offset"))
        last_flush = _extract_kv_str(stats_dict.get("last_flush_at"))
        if not last_flush:
            last_flush = _extract_kv_str(
                await self.bus.kv_get("vagas_state", "last_flush_at")
            )
        dlq_count = stats_dict.get("dlq_count")
        dlq_items = await self.bus.list_dlq(limit=1000)
        total_dlq = dlq_count if isinstance(dlq_count, int) else len(dlq_items)

        lines = ["<b>🔎 Diagnóstico detalhado:</b>"]

        lines.append("")
        lines.append("<b>Ações por status:</b>")
        status_lines: list[str] = []
        if isinstance(actions_by_status, dict) and actions_by_status:
            for status_name, count in sorted(actions_by_status.items()):
                status_lines.append(
                    f"• <b>{esc(str(status_name))}: {esc(str(count))}</b>"
                )
        else:
            status_lines.append("• nenhuma ação registrada")
        lines.append(quote("\n".join(status_lines)))

        lines.append("")
        lines.append("<b>Pastas Gmail monitoradas:</b>")
        gmail_lines: list[str] = []
        if isinstance(gmail_last_uids, dict) and gmail_last_uids:
            for folder, uid in sorted(gmail_last_uids.items()):
                gmail_lines.append(
                    f"• {code(f'{folder}: último UID {uid}')}"
                )
        else:
            gmail_lines.append("• nenhuma pasta sincronizada ainda")
        lines.append(quote("\n".join(gmail_lines)))

        lines.append("")
        lines.append("<b>Estado do bridge:</b>")
        lines.append(
            f"• <b>Telegram offset: {esc(telegram_offset or 'não definido')}</b>"
        )
        lines.append(
            f"• <b>Último flush (last_flush_at):</b> {code(last_flush or 'nunca')}"
        )

        lines.append("")
        lines.append(f"<b>Itens na DLQ ({total_dlq}):</b>")
        dlq_lines: list[str] = []
        if dlq_items:
            for idx, item in enumerate(dlq_items[-5:], start=1):
                item_id = _get_field(
                    item, "event_id", "id", "seq", "msg_id", default=str(idx)
                )
                subj = _get_field(item, "original_subject", "subject", default="?")
                err = _get_field(
                    item, "last_error", "error", "error_msg", default="erro desconhecido"
                )
                attempts = _get_field(item, "attempts", default=1)
                dlq_lines.append(
                    f"• [{code(str(item_id)[:8])}] <b>{esc(str(subj))}</b> "
                    f"(tentativas={esc(str(attempts))}): {esc(str(err))}"
                )
        else:
            dlq_lines.append("• nenhum")
        lines.append(quote("\n".join(dlq_lines)))

        return "\n".join(lines)

    async def _handle_funil(self, status_filter: str | None) -> str:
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
            return f"<b>❌ Erro:</b> não foi possível executar {code('python3 mem.py funnel')}."
        except OSError as exc:
            return f"<b>❌ Erro ao abrir diretório do organizador:</b> {esc(str(exc))}"

        try:
            stdout_b, stderr_b = await asyncio.wait_for(proc.communicate(), timeout=20)
        except TimeoutError:
            try:
                proc.kill()
                await proc.wait()
            except ProcessLookupError:
                pass
            return f"<b>⏱ Timeout</b> executando {code('python3 mem.py funnel')}."

        out = stdout_b.decode("utf-8", errors="replace").strip()
        err = stderr_b.decode("utf-8", errors="replace").strip()
        if proc.returncode != 0:
            detail = err or out or f"exit {proc.returncode}"
            return f"<b>❌ Erro ao consultar funil:</b> {esc(detail)}"
        if not out:
            return "<b>🗂 Funil de Vagas:</b> vazio."

        header = (
            f"<b>🗂 Funil de Vagas ({esc(status_filter.strip().upper())}):</b>"
            if status_filter
            else "<b>🗂 Funil de Vagas:</b>"
        )
        formatted: list[str] = [header]
        for raw_line in out.splitlines():
            line = raw_line.strip()
            if not line:
                continue
            match = _FUNNEL_LINE_RE.match(line)
            if not match:
                formatted.append(esc(line))
                continue
            vaga_id, status_raw, empresa, titulo, modalidade, local = match.groups()
            status_upper = status_raw.strip().upper()
            icon = _FUNNEL_STATUS_ICONS.get(status_upper, "🔹")
            formatted.append(
                f"{icon} {code('#' + vaga_id)} [<b>{esc(status_upper)}</b>] "
                f"<b>{esc(empresa)}</b> — {esc(titulo)} "
                f"(<i>{esc(modalidade.strip())} | {esc(local.strip())}</i>)"
            )
        return "\n".join(formatted)

    async def _handle_fila(self) -> str:
        actions = await self.bus.list_actions(statuses=list(_ACTIVE_QUEUE_STATUSES))
        if not actions:
            return "<b>📋 Fila vazia.</b> Nenhuma ação pendente de aprovação ou lembrete."

        grouped: dict[str, list[Any]] = {}
        for action in actions:
            batch_key = _get_field(action, "batch_id", default="") or "Sem lote"
            grouped.setdefault(str(batch_key), []).append(action)

        lines = [f"<b>📋 Fila pendente ({len(actions)}):</b>"]
        for batch_key in sorted(grouped.keys(), key=natural_id_key):
            items = sorted(
                grouped[batch_key],
                key=lambda a: natural_id_key(
                    str(_get_field(a, "short_id", "id", default=""))
                ),
            )
            lines.append("")
            if batch_key != "Sem lote":
                lines.append(
                    f"📦 <b>Lote {esc(batch_key)}</b> · <i>{len(items)} vaga(s)</i>"
                )
            else:
                lines.append(f"📦 <b>Sem lote</b> · <i>{len(items)} vaga(s)</i>")

            cards_html = "\n\n".join(_format_action_line(item) for item in items)
            lines.append(quote(cards_html, expandable=len(items) > 5))

            if batch_key != "Sem lote":
                first_sid = str(
                    _get_field(items[0], "short_id", "id", default="")
                ).strip()
                lines.append(
                    f"👉 {code(f'SIM {batch_key}')} · "
                    f"{code(f'VER {first_sid}')} · "
                    f"{code(f'PULAR {batch_key}')}"
                )
        return "\n".join(lines)

    async def _handle_erros(self) -> str:
        dlq_items = await self.bus.list_dlq()
        if not dlq_items:
            return "<b>✅ Nenhum erro na DLQ.</b>"

        lines = [f"<b>🚨 Itens na DLQ ({len(dlq_items)}):</b>"]
        for idx, item in enumerate(dlq_items, start=1):
            item_id = str(
                _get_field(item, "event_id", "id", "seq", "msg_id", default=str(idx))
            )
            subj = str(_get_field(item, "original_subject", "subject", default="?"))
            err = str(
                _get_field(
                    item, "last_error", "error", "error_msg", default="erro desconhecido"
                )
            )
            attempts = _get_field(item, "attempts", default=1)
            lines.append(
                f"• [{code(f'E{idx} | {item_id[:8]}')}] <b>{esc(subj)}</b> "
                f"(tentativas={esc(str(attempts))}): {esc(err)}"
            )
        return "\n".join(lines)

    async def _handle_reprocessar(self, target: str | None) -> str:
        effective_target = (target or "todos").strip() or "todos"
        target_html = code(effective_target)
        result = await self.bus.replay_dlq(effective_target)
        if isinstance(result, int):
            return (
                f"<b>♻️ Reprocessamento DLQ</b> ({target_html}): "
                f"{result} item(ns) reprocessado(s)."
            )
        if isinstance(result, dict):
            summary = ", ".join(
                f"{code(f'{k}={v}')}" for k, v in result.items()
            )
            return f"<b>♻️ Reprocessamento DLQ</b> ({target_html}): {summary}"
        if isinstance(result, list):
            return (
                f"<b>♻️ Reprocessamento DLQ</b> ({target_html}): "
                f"{len(result)} item(ns) reprocessado(s)."
            )
        return f"<b>♻️ Reprocessamento DLQ</b> ({target_html}): {esc(str(result))}"

    @staticmethod
    def _accepts_kwarg(fn: Callable[..., Any], kwarg: str) -> bool:
        try:
            params = inspect.signature(fn).parameters.values()
        except (TypeError, ValueError):
            return False
        return any(
            p.name == kwarg or p.kind == inspect.Parameter.VAR_KEYWORD
            for p in params
        )

    async def _handle_email(self, days: int | None = None) -> str:
        if self.email_refresh_callback is None:
            return (
                "<b>⚠️ Triagem de e-mail sob demanda não configurada</b> "
                f"({code('GMAIL_USER')} / {code('GMAIL_APP_PASSWORD')} ausentes)."
            )

        try:
            if days is not None and self._accepts_kwarg(self.email_refresh_callback, "days"):
                try:
                    result = await _maybe_await(self.email_refresh_callback, days=days)
                except TypeError:
                    result = await _maybe_await(self.email_refresh_callback)
            else:
                result = await _maybe_await(self.email_refresh_callback)
        except Exception as exc:  # noqa: BLE001
            return f"<b>❌ Erro ao executar triagem de e-mail:</b> {esc(str(exc))}"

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
                "<b>📧 Triagem de e-mail concluída:</b>\n"
                f"• {code(f'processados={processed}')}\n"
                f"• {code(f'atualizações={updates}')}\n"
                f"• {code(f'lembretes={reminders}')}"
            )
        if isinstance(result, str) and result.strip():
            return esc(result.strip())
        if result is None:
            return "<b>📧 Triagem de e-mail concluída.</b>"
        return f"<b>📧 Triagem de e-mail concluída:</b> {esc(str(result))}"

    async def _handle_buscar(self) -> str:
        if self.jobs_refresh_callback is None:
            return "<b>⚠️ Busca automática de vagas não está conectada.</b>"

        try:
            result = await _maybe_await(self.jobs_refresh_callback)
        except Exception as exc:  # noqa: BLE001
            return f"<b>❌ Erro ao executar busca de vagas:</b> {esc(str(exc))}"

        if isinstance(result, dict):
            encontradas = result.get(
                "encontradas",
                result.get("found", result.get("fetched", result.get("total", 0))),
            )
            enfileiradas = result.get(
                "enfileiradas",
                result.get(
                    "enqueued", result.get("queued", result.get("actions_created", 0))
                ),
            )
            bloqueadas_gate = result.get(
                "bloqueadas_gate",
                result.get("blocked_gate", result.get("gate_blocked", 0)),
            )
            abaixo_score = result.get(
                "abaixo_score",
                result.get("below_score", result.get("low_score", 0)),
            )
            return (
                "<b>🔍 Busca de vagas concluída:</b>\n"
                f"• {code(f'encontradas={encontradas}')}\n"
                f"• {code(f'enfileiradas={enfileiradas}')}\n"
                f"• {code(f'bloqueadas_gate={bloqueadas_gate}')}\n"
                f"• {code(f'abaixo_score={abaixo_score}')}"
            )
        if isinstance(result, str) and result.strip():
            return esc(result.strip())
        if result is None:
            return "<b>🔍 Busca de vagas concluída.</b>"
        return f"<b>🔍 Busca de vagas concluída:</b> {esc(str(result))}"

    async def _handle_atualizar(self) -> str:
        refresh_errors: list[str] = []
        for cb in self.refresh_callbacks:
            try:
                await _maybe_await(cb)
            except Exception as exc:  # noqa: BLE001
                refresh_errors.append(str(exc))

        buffered = await self.bus.list_buffered_notifications()
        if not buffered:
            if refresh_errors:
                return (
                    "<i>Nenhuma novidade no momento.</i>\n"
                    f"<b>⚠️ Avisos na atualização:</b> {esc('; '.join(refresh_errors))}"
                )
            return "<i>Nenhuma novidade no momento.</i>"

        action_ids = list(
            dict.fromkeys(
                item.action_short_id.strip()
                for item in buffered
                if item.action_short_id and item.action_short_id.strip()
            )
        )
        batch_id: str | None = None
        if action_ids:
            batch_id = _extract_batch_id(await self.bus.create_batch(action_ids))

        try:
            digest_text = format_digest(buffered, batch_id=batch_id, html_mode=True)
        except TypeError as exc:
            if "html_mode" not in str(exc):
                raise
            digest_text = format_digest(buffered, batch_id=batch_id)
        await self.bus.remove_buffered_notifications([item.id for item in buffered])
        now_tz = datetime.now(ZoneInfo(self.settings.notify_tz)).isoformat()
        await self.bus.kv_put("vagas_state", "last_flush_at", now_tz)

        if refresh_errors:
            digest_text = (
                f"{digest_text}\n\n"
                f"<b>⚠️ Avisos na atualização:</b> {esc('; '.join(refresh_errors))}"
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
                if hasattr(res, "ok"):
                    if not res.ok:
                        err = (
                            getattr(res, "error", None)
                            or getattr(res, "message", None)
                            or "falha desconhecida"
                        )
                        return f"• {esc(sid)}: erro ao despachar ({esc(str(err))})"

                    parts: list[str] = []
                    email_sent_to = getattr(res, "email_sent_to", None)
                    if email_sent_to:
                        parts.append(f"e-mail para {code(str(email_sent_to))}")
                    attachment_name = getattr(res, "attachment_name", None)
                    if attachment_name:
                        parts.append(f"PDF {code(str(attachment_name))}")
                    github_comment_url = getattr(res, "github_comment_url", None)
                    github_commented = getattr(res, "github_commented", None) or getattr(
                        res, "github_comment_posted", None
                    )
                    if github_comment_url:
                        parts.append(link(str(github_comment_url), "comentário GitHub"))
                    elif github_commented:
                        parts.append("comentou no GitHub")
                    vaga_db_id = getattr(res, "vaga_db_id", None)
                    if vaga_db_id is not None and str(vaga_db_id).strip():
                        parts.append(f"vagas.db {code(f'#{vaga_db_id}')}")

                    message = getattr(res, "message", None)
                    if not parts and message:
                        parts.append(esc(str(message).strip()))
                    detail = f" ({', '.join(parts)})" if parts else ""
                    return f"• {esc(sid)}: despachada{detail}"

                detail = (
                    f" ({esc(res.strip())})"
                    if isinstance(res, str) and res.strip()
                    else ""
                )
                return f"• {esc(sid)}: despachada{detail}"
            except Exception as exc:  # noqa: BLE001
                await self.bus.update_action_status(sid, "FAILED", error_msg=str(exc))
                return f"• {esc(sid)}: erro ao despachar ({esc(str(exc))})"

        await self.bus.update_action_status(sid, "APPROVED")
        await self.bus.publish(
            "vagas.dispatch.requested",
            {
                "action_short_id": sid,
                "batch_id": _get_field(action, "batch_id", default=None),
            },
        )
        return f"• {esc(sid)}: aprovada e enviada para fila de disparo"

    async def _handle_sim(self, raw_args: str) -> str:
        if not raw_args.strip():
            return (
                f"Informe o alvo: ex. {code('SIM A1')}, {code('SIM A1 A2')}, "
                f"{code('SIM L1')} ou {code('SIM TODAS')}."
            )

        targets = await self._resolve_targets(raw_args)
        if not targets:
            return f"Nenhuma ação encontrada para: {code(raw_args.strip())}"

        results: list[str] = []
        for action in targets:
            results.append(await self._approve_action(action))
        return "<b>✅ Resultado:</b>\n" + "\n".join(results)

    async def _handle_pular(self, raw_args: str) -> str:
        if not raw_args.strip():
            return (
                f"Informe o alvo: ex. {code('PULAR A1')}, {code('PULAR A1 A2')}, "
                f"{code('PULAR L1')} ou {code('PULAR TODAS')}."
            )

        targets = await self._resolve_targets(raw_args)
        if not targets:
            return f"Nenhuma ação encontrada para: {code(raw_args.strip())}"

        skipped_ids: list[str] = []
        for action in targets:
            sid = str(_get_field(action, "short_id", default="")).strip()
            await self.bus.update_action_status(sid, "SKIPPED")
            skipped_ids.append(sid)
        return f"<b>⏭ Ações puladas (SKIPPED):</b> {code(', '.join(skipped_ids))}"

    async def _handle_testar(self, short_id: str | None = None) -> str:
        if self.test_dispatch_callback is None:
            return (
                "<b>⚠️ Envio de teste não configurado</b> "
                f"({code('GMAIL_USER')} / {code('GMAIL_APP_PASSWORD')} ausentes)."
            )

        action: PendingAction | None = None
        if short_id and short_id.strip():
            sid = short_id.strip().upper()
            action = await self.bus.get_action(sid)
            if action is None:
                return f"Ação <b>{esc(sid)}</b> não encontrada."

        try:
            res = await _maybe_await(self.test_dispatch_callback, action)
        except Exception as exc:  # noqa: BLE001
            return f"<b>❌ Erro ao enviar e-mail de teste:</b> {esc(str(exc))}"

        ok = bool(_get_field(res, "ok", default=False))
        if not ok:
            err = _get_field(res, "error", "message", default="falha desconhecida")
            return f"<b>❌ Falha no envio de teste:</b> {esc(str(err))}"

        email_sent_to = str(
            _get_field(
                res,
                "email_sent_to",
                "to",
                default=self.settings.gmail_user or "",
            )
        ).strip()
        subject = str(_get_field(res, "subject", default="")).strip()
        attachment_name = str(_get_field(res, "attachment_name", default="")).strip()
        preview = str(
            _get_field(res, "github_comment_preview", default="")
        ).strip()

        lines = ["🧪 <b>E-mail de teste enviado!</b>"]
        if email_sent_to:
            lines.append(f"• <b>Para:</b> {code(email_sent_to)}")
        if subject:
            lines.append(f"• <b>Assunto:</b> <i>{esc(subject)}</i>")
        if attachment_name:
            lines.append(f"• <b>PDF anexado:</b> {code(attachment_name)}")
        if preview:
            lines.append("")
            lines.append("<b>Prévia do comentário GitHub (não postado):</b>")
            lines.append(quote_plain(preview, expandable=True))
        lines.append("")
        lines.append(
            "<i>Nenhum recrutador foi contatado e nada foi gravado no vagas.db.</i>"
        )
        return "\n".join(lines)

    async def _handle_ver(
        self, short_id: str
    ) -> tuple[str, dict[str, Any] | None]:
        sid = short_id.strip().upper()
        action = await self.bus.get_action(sid)
        if action is None:
            return (f"Ação <b>{esc(sid)}</b> não encontrada.", None)

        details = _format_action_details(action)
        markup = {
            "inline_keyboard": [
                [
                    {"text": f"Aprovar {sid}", "callback_data": f"approve:{sid}"},
                    {"text": f"Pular {sid}", "callback_data": f"skip:{sid}"},
                ],
                [
                    {"text": f"🧪 Testar {sid}", "callback_data": f"test:{sid}"},
                ],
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
            return f"<b>❌ Erro ao consultar agente:</b> {esc(reply.error)}"
        if reply.error and reply.text:
            converted = markdown_to_telegram_html(reply.text)
            return (
                f"{converted}\n\n"
                f"<i>⚠️ [Aviso do provedor: {esc(reply.error)}]</i>"
            )
        if reply.text:
            return markdown_to_telegram_html(reply.text)
        return "<i>(Agente retornou resposta vazia)</i>"

    async def handle_message(
        self, chat_id: str | int, text: str
    ) -> tuple[str, dict[str, Any] | None]:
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
        if lower == "/detalhes":
            return (await self._handle_detalhes(), None)
        if lower == "/fila":
            return (await self._handle_fila(), None)
        if lower == "/erros":
            return (await self._handle_erros(), None)
        email_match = re.match(r"^/email(?:\s+(.*))?$", raw, flags=re.IGNORECASE)
        if email_match:
            raw_days = (email_match.group(1) or "").strip()
            days: int | None = None
            if raw_days:
                if not raw_days.isdigit() or int(raw_days) < 1:
                    return (
                        f"Uso: {code('/email [dias]')} (ex.: {code('/email 7')}).",
                        None,
                    )
                days = int(raw_days)
            return (await self._handle_email(days=days), None)
        if lower == "/buscar":
            return (await self._handle_buscar(), None)
        testar_match = re.match(
            r"^/?testar(?:\s+(\S+))?$", raw, flags=re.IGNORECASE
        )
        if testar_match:
            return (await self._handle_testar(testar_match.group(1)), None)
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
            return ("Callback inválido", f"Dados de callback inválidos: {code(repr(data))}")

        if op == "view":
            action = await self.bus.get_action(target)
            if action is None:
                return (f"{target} não encontrada", f"Ação <b>{esc(target)}</b> não encontrada.")
            return (f"Detalhes {target}", _format_action_details(action))

        if op == "skip":
            action = await self.bus.get_action(target)
            if action is None:
                return (f"{target} não encontrada", f"Ação <b>{esc(target)}</b> não encontrada.")
            await self.bus.update_action_status(target, "SKIPPED")
            return (f"{target} pulada", f"Ação <b>{esc(target)}</b> marcada como {code('SKIPPED')}.")

        if op == "approve":
            action = await self.bus.get_action(target)
            if action is None:
                return (f"{target} não encontrada", f"Ação <b>{esc(target)}</b> não encontrada.")
            summary = await self._approve_action(action)
            return (f"{target} processada", summary)

        if op == "test":
            msg = await self._handle_testar(target)
            return (f"Teste {target}", msg)

        return ("Ação desconhecida", f"Callback não suportado: {code(data)}")
