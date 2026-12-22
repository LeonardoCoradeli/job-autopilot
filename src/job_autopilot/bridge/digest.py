"""Agrupamento, formatação e janela de entrega (digest) de notificações no Telegram."""

from __future__ import annotations

from datetime import datetime, time
from typing import Any, Optional
from zoneinfo import ZoneInfo

from job_autopilot.bridge.telegram_api import TelegramClient
from job_autopilot.config import Settings
from job_autopilot.messaging import BaseEventBus, NotificationItem

_CATEGORY_ORDER = ("email", "vaga", "lembrete", "sistema")
_CATEGORY_LABELS = {
    "email": "E-mails",
    "vaga": "Vagas",
    "lembrete": "Lembretes",
    "sistema": "Sistema",
}


def _parse_hhmm(value: str) -> time:
    parts = value.strip().split(":")
    if len(parts) != 2:
        raise ValueError(f"Horário inválido (esperado HH:MM): {value!r}")
    hour = int(parts[0])
    minute = int(parts[1])
    return time(hour=hour, minute=minute)


def _ensure_tz(now: Optional[datetime], tz_name: str) -> datetime:
    tz = ZoneInfo(tz_name)
    if now is None:
        return datetime.now(tz)
    if now.tzinfo is None:
        return now.replace(tzinfo=tz)
    return now.astimezone(tz)


def is_within_notify_window(
    now: Optional[datetime] = None,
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


def format_digest(
    items: list[NotificationItem], batch_id: Optional[str] = None
) -> str:
    """Formata uma lista de NotificationItem agrupada por categoria em texto puro."""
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
    target_chat_id: Optional[str] = None,
    now: Optional[datetime] = None,
) -> dict[str, Any]:
    """Drena notificações bufferizadas e envia digest ao Telegram respeitando a janela."""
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

    action_ids = list(
        dict.fromkeys(
            item.action_short_id.strip()
            for item in buffered
            if item.action_short_id and item.action_short_id.strip()
        )
    )

    batch_id: Optional[str] = None
    if action_ids:
        batch_id = _extract_batch_id(await bus.create_batch(action_ids))

    text = format_digest(buffered, batch_id=batch_id)
    dest = str(
        target_chat_id or settings.telegram_notify_chat_id or settings.telegram_chat_id or ""
    ).strip()
    notification_ids = [item.id for item in buffered]

    try:
        if not dest:
            raise ValueError("Chat ID de destino não configurado para envio de digest.")
        await tg.send_message(dest, text)
    except Exception as exc:
        await bus.publish_dlq(
            "vagas.notify.digest",
            {
                "text": text,
                "batch_id": batch_id,
                "notification_ids": notification_ids,
            },
            str(exc),
            1,
        )
        await bus.remove_buffered_notifications(notification_ids)
        return {"flushed": 0, "dlq": True, "error": str(exc)}

    await bus.remove_buffered_notifications(notification_ids)
    flush_dt = _ensure_tz(now, settings.notify_tz)
    await bus.kv_put("vagas_state", "last_flush_at", flush_dt.isoformat())
    return {"flushed": len(buffered), "batch_id": batch_id, "text": text}
