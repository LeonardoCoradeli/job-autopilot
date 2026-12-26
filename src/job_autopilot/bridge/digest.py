"""Agrupamento, formatação e janela de entrega (digest) de notificações no Telegram."""

from __future__ import annotations

from datetime import datetime, time
from typing import Any
from zoneinfo import ZoneInfo

from job_autopilot.bridge.formatting import code, esc, link, quote
from job_autopilot.bridge.telegram_api import TelegramClient
from job_autopilot.config import Settings
from job_autopilot.messaging import BaseEventBus, NotificationItem

MAX_JOBS_PER_BATCH = 3

_CATEGORY_ORDER = ("email", "vaga", "lembrete", "sistema")
_CATEGORY_LABELS = {
    "email": "E-mails",
    "vaga": "Vagas",
    "lembrete": "Lembretes",
    "sistema": "Sistema",
}
_CHANNEL_LABELS: dict[str, str] = {
    "email_and_github_comment": "✉️ E-mail + Ping GitHub",
    "github_comment": "💬 Comentário GitHub",
    "manual_portal": "🌐 Portal externo",
    "email": "✉️ E-mail",
}


def escape_html(text: str) -> str:
    """Escapa caracteres especiais HTML para envio seguro com parse_mode='HTML'."""
    return esc(text)


def _parse_hhmm(value: str) -> time:
    parts = value.strip().split(":")
    if len(parts) != 2:
        raise ValueError(f"Horário inválido (esperado HH:MM): {value!r}")
    hour = int(parts[0])
    minute = int(parts[1])
    return time(hour=hour, minute=minute)


def _ensure_tz(now: datetime | None, tz_name: str) -> datetime:
    tz = ZoneInfo(tz_name)
    if now is None:
        return datetime.now(tz)
    if now.tzinfo is None:
        return now.replace(tzinfo=tz)
    return now.astimezone(tz)


def is_within_notify_window(
    now: datetime | None = None,
    start_hhmm: str = "13:00",
    end_hhmm: str = "22:00",
    tz_name: str = "America/Sao_Paulo",
) -> bool:
    """Retorna True se `now` estiver no intervalo [start_hhmm, end_hhmm) no fuso informado."""
    localized = _ensure_tz(now, tz_name)
    current_time = localized.timetz().replace(tzinfo=None)
    start_t = _parse_hhmm(start_hhmm)
    end_t = _parse_hhmm(end_hhmm)

    if start_t <= end_t:
        return start_t <= current_time < end_t
    return current_time >= start_t or current_time < end_t


def _format_channel_html(raw_value: str) -> str:
    if "->" in raw_value:
        chan_part, target_part = raw_value.split("->", 1)
        chan_key = chan_part.strip()
        target_val = target_part.strip()
    else:
        chan_key = raw_value.strip()
        target_val = ""

    chan_label = _CHANNEL_LABELS.get(chan_key, esc(chan_key))
    if not target_val:
        return f"<b>Canal:</b> {chan_label}"

    if target_val.startswith(("http://", "https://")):
        lower_url = target_val.lower()
        link_label = "issue" if ("github.com" in lower_url or "/issues/" in lower_url) else "abrir"
        return f"<b>Canal:</b> {chan_label} ({link(target_val, link_label)})"
    if "@" in target_val:
        return f"<b>Canal:</b> {chan_label} ({code(target_val)})"
    return f"<b>Canal:</b> {chan_label} ({esc(target_val)})"


def _format_body_line_html(raw_line: str) -> str | None:
    stripped = raw_line.strip()
    if not stripped:
        return None

    if stripped.startswith("Canal:"):
        return _format_channel_html(stripped[len("Canal:") :].strip())

    if stripped.startswith("Link:"):
        raw_url = stripped[len("Link:") :].strip()
        if not raw_url:
            return None
        if raw_url.startswith(("http://", "https://")):
            return f"🔗 {link(raw_url, 'Abrir vaga')}"
        return f"🔗 <b>Link:</b> {esc(raw_url)}"

    if stripped.startswith("Matches:"):
        val = stripped[len("Matches:") :].strip()
        return f"✅ <b>Matches:</b> {esc(val)}" if val else None

    if stripped.startswith("Gaps:"):
        val = stripped[len("Gaps:") :].strip()
        return f"⚠️ <b>Gaps:</b> {esc(val)}" if val else None

    if stripped.startswith("Alertas:"):
        val = stripped[len("Alertas:") :].strip()
        return f"🚨 <b>Alertas:</b> {esc(val)}" if val else None

    return esc(stripped)


def _format_card_body_html(body: str) -> list[str]:
    rendered: list[str] = []
    quote_lines: list[str] = []

    def _flush_quote() -> None:
        if quote_lines:
            rendered.append(quote("\n".join(quote_lines)))
            quote_lines.clear()

    for body_line in body.splitlines():
        stripped = body_line.strip()
        if not stripped:
            continue
        if stripped.startswith(("Matches:", "Gaps:", "Alertas:")):
            formatted_line = _format_body_line_html(stripped)
            if formatted_line:
                quote_lines.append(formatted_line)
            continue

        _flush_quote()
        formatted_line = _format_body_line_html(stripped)
        if formatted_line:
            rendered.append(formatted_line)

    _flush_quote()
    return rendered


def _format_digest_plain(
    items: list[NotificationItem],
    ordered_categories: list[str],
    grouped: dict[str, list[NotificationItem]],
    batch_id: str | None = None,
) -> str:
    header = (
        f"Atualizações — Lote {batch_id} ({len(items)})"
        if batch_id
        else f"Atualizações ({len(items)})"
    )
    lines: list[str] = [header]

    action_ids: list[str] = []
    seen_ids: set[str] = set()

    for cat in ordered_categories:
        label = _CATEGORY_LABELS.get(cat, cat.capitalize())
        lines.append("")
        lines.append(f"[{label}]")
        for item in grouped[cat]:
            sid = (item.action_short_id or "").strip()
            if sid and sid not in seen_ids:
                seen_ids.add(sid)
                action_ids.append(sid)

            prefix = f"- [{sid}] " if sid else "- "
            lines.append(f"{prefix}{item.title}".strip())
            body = (item.body or "").strip()
            if body:
                for body_line in body.splitlines():
                    lines.append(f"  {body_line.strip()}")

    if batch_id and action_ids:
        sample = " ".join(action_ids[:2])
        first_id = action_ids[0]
        lines.append("")
        lines.append(
            f"Comandos: SIM {batch_id} | SIM {sample} | VER {first_id} | PULAR {batch_id}"
        )

    return "\n".join(lines).strip()


def format_digest(
    items: list[NotificationItem],
    batch_id: str | None = None,
    html_mode: bool = True,
) -> str:
    """Formata uma lista de NotificationItem em HTML limpo (padrão) ou texto puro."""
    if not items:
        return "Nenhuma notificação pendente."

    grouped: dict[str, list[NotificationItem]] = {}
    for item in items:
        cat = (item.category or "sistema").strip().lower()
        grouped.setdefault(cat, []).append(item)

    ordered_categories = [c for c in _CATEGORY_ORDER if c in grouped]
    for cat in grouped:
        if cat not in ordered_categories:
            ordered_categories.append(cat)

    if not html_mode:
        return _format_digest_plain(items, ordered_categories, grouped, batch_id=batch_id)

    header = (
        f"📦 <b>Lote {esc(batch_id)} — Atualizações ({len(items)})</b>"
        if batch_id
        else f"🔔 <b>Atualizações ({len(items)})</b>"
    )
    lines: list[str] = [header, ""]

    action_ids: list[str] = []
    seen_ids: set[str] = set()
    show_cat_headers = len(ordered_categories) > 1
    card_rendered = False

    for cat in ordered_categories:
        if show_cat_headers:
            label = _CATEGORY_LABELS.get(cat, cat.capitalize())
            if card_rendered:
                lines.append("")
            lines.append(f"<b>[{esc(label)}]</b>")
            card_rendered = False

        for item in grouped[cat]:
            if card_rendered:
                lines.append("━━━━━━━━━━━━━━━━━━")

            sid = (item.action_short_id or "").strip()
            if sid and sid not in seen_ids:
                seen_ids.add(sid)
                action_ids.append(sid)

            if sid:
                lines.append(f"🔹 <b>{esc(sid)}</b> — <b>{esc(item.title)}</b>")
            else:
                lines.append(f"• <b>{esc(item.title)}</b>")

            body = (item.body or "").strip()
            if body:
                lines.extend(_format_card_body_html(body))

            card_rendered = True

    if batch_id and action_ids:
        sample = " ".join(action_ids[:2])
        first_id = action_ids[0]
        lines.append("")
        lines.append(
            f"👉 {code(f'SIM {batch_id}')} · "
            f"{code(f'SIM {sample}')} · "
            f"{code(f'VER {first_id}')} · "
            f"{code(f'PULAR {batch_id}')}"
        )

    return "\n".join(lines).strip()


def _extract_batch_id(raw_batch: Any) -> str:
    if isinstance(raw_batch, str):
        return raw_batch
    for attr in ("batch_id", "id"):
        val = getattr(raw_batch, attr, None)
        if val:
            return str(val)
    if isinstance(raw_batch, dict):
        for key in ("batch_id", "id"):
            if raw_batch.get(key):
                return str(raw_batch[key])
    return str(raw_batch)


async def flush_digest(
    bus: BaseEventBus,
    tg: TelegramClient,
    settings: Settings,
    *,
    force: bool = False,
    target_chat_id: str | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Drena notificações bufferizadas e envia digest HTML em lotes incrementais."""
    buffered = await bus.list_buffered_notifications()

    if not force and not is_within_notify_window(
        now=now,
        start_hhmm=settings.notify_window_start,
        end_hhmm=settings.notify_window_end,
        tz_name=settings.notify_tz,
    ):
        return {"flushed": 0, "deferred": len(buffered), "reason": "quiet_hours"}

    if not buffered:
        return {"flushed": 0, "deferred": 0, "reason": "empty"}

    dest = str(
        target_chat_id or settings.telegram_notify_chat_id or settings.telegram_chat_id or ""
    ).strip()

    job_items = [
        item
        for item in buffered
        if (item.category or "").lower() == "vaga"
        and (item.action_short_id or "").strip()
    ]
    job_obj_ids = {id(item) for item in job_items}
    other_items = [item for item in buffered if id(item) not in job_obj_ids]

    total_flushed = 0
    batch_ids: list[str] = []
    sent_texts: list[str] = []
    dlq_count = 0
    last_error: str | None = None

    if other_items:
        other_action_ids = list(
            dict.fromkeys(
                item.action_short_id.strip()
                for item in other_items
                if item.action_short_id and item.action_short_id.strip()
            )
        )
        other_batch_id: str | None = None
        if other_action_ids:
            other_batch_id = _extract_batch_id(await bus.create_batch(other_action_ids))

        other_text = format_digest(other_items, batch_id=other_batch_id, html_mode=True)
        other_ids = [item.id for item in other_items]
        try:
            if not dest:
                raise ValueError(
                    "Chat ID de destino não configurado para envio de digest."
                )
            await tg.send_message(dest, other_text, parse_mode="HTML")
        except Exception as exc:  # noqa: BLE001
            await bus.publish_dlq(
                "vagas.notify.digest",
                {
                    "text": other_text,
                    "batch_id": other_batch_id,
                    "notification_ids": other_ids,
                },
                str(exc),
                1,
            )
            await bus.remove_buffered_notifications(other_ids)
            dlq_count += 1
            last_error = str(exc)
        else:
            await bus.remove_buffered_notifications(other_ids)
            flush_dt = _ensure_tz(now, settings.notify_tz)
            await bus.kv_put("vagas_state", "last_flush_at", flush_dt.isoformat())
            total_flushed += len(other_items)
            if other_batch_id:
                batch_ids.append(other_batch_id)
            sent_texts.append(other_text)

    job_chunks = [
        job_items[i : i + MAX_JOBS_PER_BATCH]
        for i in range(0, len(job_items), MAX_JOBS_PER_BATCH)
    ]

    for chunk in job_chunks:
        chunk_action_ids = list(
            dict.fromkeys(
                item.action_short_id.strip()
                for item in chunk
                if item.action_short_id and item.action_short_id.strip()
            )
        )
        chunk_ids = [item.id for item in chunk]
        batch_id = _extract_batch_id(await bus.create_batch(chunk_action_ids))
        text = format_digest(chunk, batch_id=batch_id, html_mode=True)

        try:
            if not dest:
                raise ValueError(
                    "Chat ID de destino não configurado para envio de digest."
                )
            await tg.send_message(dest, text, parse_mode="HTML")
        except Exception as exc:  # noqa: BLE001
            await bus.publish_dlq(
                "vagas.notify.digest",
                {
                    "text": text,
                    "batch_id": batch_id,
                    "notification_ids": chunk_ids,
                },
                str(exc),
                1,
            )
            await bus.remove_buffered_notifications(chunk_ids)
            dlq_count += 1
            last_error = str(exc)
        else:
            await bus.remove_buffered_notifications(chunk_ids)
            flush_dt = _ensure_tz(now, settings.notify_tz)
            await bus.kv_put("vagas_state", "last_flush_at", flush_dt.isoformat())
            total_flushed += len(chunk)
            batch_ids.append(batch_id)
            sent_texts.append(text)

    result: dict[str, Any] = {
        "flushed": total_flushed,
        "batch_id": batch_ids[-1] if batch_ids else None,
        "batch_ids": batch_ids,
        "messages_sent": len(sent_texts),
        "text": "\n\n".join(sent_texts),
    }
    if dlq_count > 0:
        result["dlq"] = True
        if last_error is not None:
            result["error"] = last_error
    return result
