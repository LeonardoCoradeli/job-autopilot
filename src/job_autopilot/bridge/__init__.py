"""Ponte Telegram: cliente Bot API, digest de notificações, roteador e daemon."""

from job_autopilot.bridge.digest import (
    flush_digest,
    format_digest,
    is_within_notify_window,
)
from job_autopilot.bridge.router import CommandRouter
from job_autopilot.bridge.telegram_api import (
    TelegramClient,
    TelegramError,
    split_message,
)

__all__ = [
    "CommandRouter",
    "TelegramClient",
    "TelegramError",
    "flush_digest",
    "format_digest",
    "is_within_notify_window",
    "split_message",
]
