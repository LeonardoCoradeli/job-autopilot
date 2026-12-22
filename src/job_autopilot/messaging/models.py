"""Modelos de dados serializáveis para eventos, notificações e ações pendentes."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from typing import Any, Self


def utc_now_iso() -> str:
    """Retorna timestamp UTC atual em formato ISO-8601."""
    return datetime.now(UTC).isoformat()


def _decode_json(raw: str | bytes) -> dict[str, Any]:
    text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
    data = json.loads(text)
    if not isinstance(data, dict):
        raise ValueError("Payload JSON deve representar um objeto.")  # noqa: TRY004
    return data


@dataclass
class EventEnvelope:
    """Envelope padrão de evento publicado no barramento."""

    event_id: str
    subject: str
    payload: dict[str, Any]
    created_at: str
    attempts: int = 0
    max_attempts: int = 5
    last_error: str = ""
    dedup_key: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Self:
        return cls(
            event_id=str(data["event_id"]),
            subject=str(data["subject"]),
            payload=dict(data.get("payload") or {}),
            created_at=str(data.get("created_at", "")),
            attempts=int(data.get("attempts", 0)),
            max_attempts=int(data.get("max_attempts", 5)),
            last_error=str(data.get("last_error", "")),
            dedup_key=data.get("dedup_key"),
        )

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False)

    @classmethod
    def from_json(cls, raw: str | bytes) -> Self:
        return cls.from_dict(_decode_json(raw))


@dataclass
class NotificationItem:
    """Item de notificação armazenado em buffer e/ou enviado ao canal."""

    id: str
    category: str
    title: str
    body: str
    priority: str = "normal"
    action_short_id: str | None = None
    batch_id: str | None = None
    created_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Self:
        return cls(
            id=str(data["id"]),
            category=str(data["category"]),
            title=str(data["title"]),
            body=str(data["body"]),
            priority=str(data.get("priority", "normal")),
            action_short_id=data.get("action_short_id"),
            batch_id=data.get("batch_id"),
            created_at=str(data.get("created_at", "")),
        )

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False)

    @classmethod
    def from_json(cls, raw: str | bytes) -> Self:
        return cls.from_dict(_decode_json(raw))


@dataclass
class PendingAction:
    """Ação pendente de aprovação ou lembrete associada a uma vaga/candidatura."""

    short_id: str
    source: str
    channel: str
    target: str
    company: str
    title: str
    dedup_key: str | None = None
    batch_id: str | None = None
    url: str = ""
    score: float = 0.0
    matches: list[str] = field(default_factory=list)
    gaps: list[str] = field(default_factory=list)
    alerts: list[str] = field(default_factory=list)
    cv_path: str = ""
    cv_attachment_name: str = ""
    draft_subject: str = ""
    draft_body: str = ""
    github_comment_body: str = ""
    status: str = "PENDING_APPROVAL"
    error_msg: str = ""
    created_at: str = ""
    updated_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Self:
        return cls(
            short_id=str(data["short_id"]),
            source=str(data["source"]),
            channel=str(data["channel"]),
            target=str(data["target"]),
            company=str(data["company"]),
            title=str(data["title"]),
            dedup_key=data.get("dedup_key"),
            batch_id=data.get("batch_id"),
            url=str(data.get("url", "")),
            score=float(data.get("score", 0.0)),
            matches=[str(x) for x in (data.get("matches") or [])],
            gaps=[str(x) for x in (data.get("gaps") or [])],
            alerts=[str(x) for x in (data.get("alerts") or [])],
            cv_path=str(data.get("cv_path", "")),
            cv_attachment_name=str(data.get("cv_attachment_name", "")),
            draft_subject=str(data.get("draft_subject", "")),
            draft_body=str(data.get("draft_body", "")),
            github_comment_body=str(data.get("github_comment_body", "")),
            status=str(data.get("status", "PENDING_APPROVAL")),
            error_msg=str(data.get("error_msg", "")),
            created_at=str(data.get("created_at", "")),
            updated_at=str(data.get("updated_at", "")),
        )

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False)

    @classmethod
    def from_json(cls, raw: str | bytes) -> Self:
        return cls.from_dict(_decode_json(raw))
