"""Contratos do barramento de eventos e implementação InMemoryEventBus."""

from __future__ import annotations

import asyncio
import copy
import json
import time
import uuid
from abc import ABC, abstractmethod
from collections.abc import Sequence
from dataclasses import dataclass, field
from types import TracebackType
from typing import Any, Protocol, Self, runtime_checkable

from job_autopilot.messaging.models import (
    EventEnvelope,
    NotificationItem,
    PendingAction,
    utc_now_iso,
)

BACKOFF_SECONDS = (30, 120, 300, 900, 1800)

BUCKET_STATE = "vagas_state"
BUCKET_ACTIONS = "vagas_actions"
BUCKET_BATCHES = "vagas_batches"
BUCKET_NOTIF_BUFFER = "vagas_notif_buffer"
ALL_BUCKETS = (BUCKET_STATE, BUCKET_ACTIONS, BUCKET_BATCHES, BUCKET_NOTIF_BUFFER)


def _action_sort_key(short_id: str) -> tuple[int, int | str]:
    if short_id.startswith("A") and short_id[1:].isdigit():
        return (0, int(short_id[1:]))
    return (1, short_id)


def _subject_matches(pattern: str, subject: str) -> bool:
    """Correspondência de subjects estilo NATS (suporta * e >)."""
    pat_tokens = pattern.split(".")
    sub_tokens = subject.split(".")

    for idx, pat in enumerate(pat_tokens):
        if pat == ">":
            return idx < len(sub_tokens)
        if idx >= len(sub_tokens):
            return False
        if pat != "*" and pat != sub_tokens[idx]:
            return False

    return len(pat_tokens) == len(sub_tokens)


class QueueMessage(ABC):
    """Mensagem entregue por um consumidor de fila com suporte a ack/nak/dlq."""

    @property
    @abstractmethod
    def envelope(self) -> EventEnvelope:
        """Envelope associado à mensagem."""

    @abstractmethod
    async def ack(self) -> None:
        """Confirma processamento bem-sucedido da mensagem."""

    @abstractmethod
    async def nak(self, delay: float = 0.0) -> None:
        """Rejeita a mensagem para reentrega após delay (em segundos)."""

    @abstractmethod
    async def send_to_dlq(self, error: str) -> None:
        """Encaminha a mensagem para a Dead-Letter Queue e confirma consumo."""


@runtime_checkable
class EventBusProtocol(Protocol):
    """Protocolo estrutural do barramento de eventos e KV."""

    async def connect(self) -> None: ...
    async def close(self) -> None: ...
    async def ensure_topology(self) -> None: ...
    async def publish(
        self, subject: str, payload: dict[str, Any], dedup_key: str | None = None
    ) -> str: ...
    async def publish_dlq(
        self,
        original_subject: str,
        payload: dict[str, Any],
        error: str,
        attempts: int = 1,
    ) -> str: ...
    async def fetch_events(
        self, subject: str, durable: str, batch: int = 10, timeout: float = 1.0
    ) -> list[QueueMessage]: ...
    async def list_dlq(self, limit: int = 50) -> list[EventEnvelope]: ...
    async def replay_dlq(self, target: str = "todos") -> int: ...
    async def kv_get(self, bucket: str, key: str) -> str | None: ...
    async def kv_put(self, bucket: str, key: str, value: str) -> None: ...
    async def kv_list(self, bucket: str) -> dict[str, str]: ...
    async def kv_delete(self, bucket: str, key: str) -> None: ...


class BaseEventBus(ABC):
    """Classe base abstrata com operações de alto nível compartilhadas via KV."""

    async def __aenter__(self) -> Self:
        await self.connect()
        await self.ensure_topology()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

    @abstractmethod
    async def connect(self) -> None:
        """Estabelece conexão com o backend de mensageria."""

    @abstractmethod
    async def close(self) -> None:
        """Encerra conexão e libera recursos."""

    @abstractmethod
    async def ensure_topology(self) -> None:
        """Garante existência dos streams e buckets KV."""

    @abstractmethod
    async def publish(
        self, subject: str, payload: dict[str, Any], dedup_key: str | None = None
    ) -> str:
        """Publica evento no stream principal e retorna event_id."""

    @abstractmethod
    async def publish_dlq(
        self,
        original_subject: str,
        payload: dict[str, Any],
        error: str,
        attempts: int = 1,
    ) -> str:
        """Publica evento na Dead-Letter Queue e retorna event_id."""

    @abstractmethod
    async def fetch_events(
        self, subject: str, durable: str, batch: int = 10, timeout: float = 1.0
    ) -> list[QueueMessage]:
        """Busca até `batch` mensagens pendentes para um consumidor durável."""

    @abstractmethod
    async def list_dlq(self, limit: int = 50) -> list[EventEnvelope]:
        """Lista envelopes presentes na Dead-Letter Queue."""

    @abstractmethod
    async def replay_dlq(self, target: str = "todos") -> int:
        """Reprocessa itens da DLQ ('todos', 'all', event_id/prefixo ou índice '1'/'E1')."""

    @abstractmethod
    async def kv_get(self, bucket: str, key: str) -> str | None:
        """Obtém valor bruto (UTF-8) de uma chave no bucket KV."""

    @abstractmethod
    async def kv_put(self, bucket: str, key: str, value: str) -> None:
        """Grava valor bruto (UTF-8) no bucket KV."""

    @abstractmethod
    async def kv_list(self, bucket: str) -> dict[str, str]:
        """Retorna mapa chave -> valor de todas as entradas do bucket KV."""

    @abstractmethod
    async def kv_delete(self, bucket: str, key: str) -> None:
        """Remove chave do bucket KV (no-op se inexistente)."""

    # ------------------------------------------------------------------
    # Operações de alto nível compartilhadas
    # ------------------------------------------------------------------

    async def add_pending_action(self, action: PendingAction) -> PendingAction:
        """Registra ação pendente com deduplicação por dedup_key e ID sequencial A1..An."""
        if action.dedup_key:
            existing_map = await self.kv_list(BUCKET_ACTIONS)
            for raw in existing_map.values():
                try:
                    existing = PendingAction.from_json(raw)
                except (ValueError, KeyError, json.JSONDecodeError):
                    continue
                if existing.dedup_key == action.dedup_key:
                    return existing

        if not action.short_id:
            last_seq_raw = await self.kv_get(BUCKET_STATE, "last_action_seq")
            next_seq = int(last_seq_raw) + 1 if last_seq_raw else 1
            await self.kv_put(BUCKET_STATE, "last_action_seq", str(next_seq))
            action.short_id = f"A{next_seq}"

        now = utc_now_iso()
        if not action.created_at:
            action.created_at = now
        if not action.updated_at:
            action.updated_at = now

        await self.kv_put(BUCKET_ACTIONS, action.short_id, action.to_json())
        return action

    async def get_action(self, short_id: str) -> PendingAction | None:
        """Recupera ação pelo short_id (ex: 'A1')."""
        raw = await self.kv_get(BUCKET_ACTIONS, short_id)
        if raw is None:
            return None
        return PendingAction.from_json(raw)

    async def list_actions(
        self,
        statuses: Sequence[str] = ("PENDING_APPROVAL", "REMINDER_ONLY"),
        batch_id: str | None = None,
    ) -> list[PendingAction]:
        """Lista ações filtradas por status e/ou batch_id."""
        status_filter = set(statuses) if statuses else None
        raw_map = await self.kv_list(BUCKET_ACTIONS)
        actions: list[PendingAction] = []

        for raw in raw_map.values():
            try:
                action = PendingAction.from_json(raw)
            except (ValueError, KeyError, json.JSONDecodeError):
                continue
            if status_filter is not None and action.status not in status_filter:
                continue
            if batch_id is not None and action.batch_id != batch_id:
                continue
            actions.append(action)

        actions.sort(key=lambda item: (_action_sort_key(item.short_id), item.created_at))
        return actions

    async def update_action_status(
        self, short_id: str, new_status: str, error_msg: str = ""
    ) -> bool:
        """Atualiza status e timestamp de uma ação existente."""
        action = await self.get_action(short_id)
        if action is None:
            return False

        action.status = new_status
        action.error_msg = error_msg
        action.updated_at = utc_now_iso()
        await self.kv_put(BUCKET_ACTIONS, short_id, action.to_json())
        return True

    async def create_batch(self, action_ids: list[str]) -> str:
        """Cria lote L1..Ln em vagas_batches e vincula batch_id às ações."""
        last_seq_raw = await self.kv_get(BUCKET_STATE, "last_batch_seq")
        next_seq = int(last_seq_raw) + 1 if last_seq_raw else 1
        await self.kv_put(BUCKET_STATE, "last_batch_seq", str(next_seq))
        batch_id = f"L{next_seq}"

        now = utc_now_iso()
        batch_record = {
            "batch_id": batch_id,
            "action_ids": list(action_ids),
            "created_at": now,
        }
        await self.kv_put(BUCKET_BATCHES, batch_id, json.dumps(batch_record, ensure_ascii=False))

        for action_id in action_ids:
            action = await self.get_action(action_id)
            if action is None:
                continue
            action.batch_id = batch_id
            action.updated_at = now
            await self.kv_put(BUCKET_ACTIONS, action_id, action.to_json())

        return batch_id

    async def enqueue_notification(self, item: NotificationItem) -> str:
        """Grava notificação no buffer KV e publica evento vagas.notify.<category>."""
        if not item.id:
            item.id = uuid.uuid4().hex[:12]
        if not item.created_at:
            item.created_at = utc_now_iso()

        await self.kv_put(BUCKET_NOTIF_BUFFER, item.id, item.to_json())
        await self.publish(
            f"vagas.notify.{item.category}",
            item.to_dict(),
            dedup_key=f"notify:{item.id}",
        )
        return item.id

    async def list_buffered_notifications(self) -> list[NotificationItem]:
        """Lista notificações atualmente retidas no buffer KV."""
        raw_map = await self.kv_list(BUCKET_NOTIF_BUFFER)
        items: list[NotificationItem] = []
        for raw in raw_map.values():
            try:
                items.append(NotificationItem.from_json(raw))
            except (ValueError, KeyError, json.JSONDecodeError):
                continue
        items.sort(key=lambda item: (item.created_at, item.id))
        return items

    async def remove_buffered_notifications(self, ids: list[str]) -> None:
        """Remove notificações processadas do buffer KV."""
        for item_id in ids:
            await self.kv_delete(BUCKET_NOTIF_BUFFER, item_id)

    async def get_stats(self) -> dict[str, Any]:
        """Retorna métricas agregadas de ações, lotes, buffer e DLQ."""
        actions = await self.list_actions(statuses=())
        by_status: dict[str, int] = {}
        for action in actions:
            by_status[action.status] = by_status.get(action.status, 0) + 1

        batches = await self.kv_list(BUCKET_BATCHES)
        buffered = await self.kv_list(BUCKET_NOTIF_BUFFER)
        dlq_items = await self.list_dlq(limit=1000)
        state = await self.kv_list(BUCKET_STATE)

        seen_emails_count = 0
        gmail_last_uids: dict[str, str] = {}
        for key, value in state.items():
            if key.startswith(("seen_email.", "seen_email:")):
                seen_emails_count += 1
            elif key.startswith("gmail_last_uid."):
                gmail_last_uids[key.removeprefix("gmail_last_uid.")] = value
            elif key.startswith("gmail_last_uid:"):
                gmail_last_uids[key.removeprefix("gmail_last_uid:")] = value

        last_flush_at = state.get("last_flush_at")
        telegram_update_offset = state.get("telegram_update_offset")

        return {
            "actions_total": len(actions),
            "actions_by_status": by_status,
            "pending_actions": by_status.get("PENDING_APPROVAL", 0)
            + by_status.get("REMINDER_ONLY", 0),
            "batches_total": len(batches),
            "buffered_notifications": len(buffered),
            "dlq_count": len(dlq_items),
            "seen_emails_count": seen_emails_count,
            "gmail_last_uids": gmail_last_uids,
            "last_flush_at": last_flush_at,
            "telegram_update_offset": telegram_update_offset,
        }


@dataclass
class _InMemoryRecord:
    envelope: EventEnvelope
    # Estado por durable: "ready" | "in_flight" | "acked"
    durable_states: dict[str, str] = field(default_factory=dict)
    # Timestamp monotônico mínimo para próxima entrega por durable
    available_at: dict[str, float] = field(default_factory=dict)


class InMemoryQueueMessage(QueueMessage):
    """Implementação em memória de QueueMessage."""

    def __init__(
        self,
        bus: InMemoryEventBus,
        record: _InMemoryRecord,
        durable: str,
    ) -> None:
        self._bus = bus
        self._record = record
        self._durable = durable
        self._settled = False

    @property
    def envelope(self) -> EventEnvelope:
        return self._record.envelope

    async def ack(self) -> None:
        if self._settled:
            return
        self._settled = True
        self._record.durable_states[self._durable] = "acked"

    async def nak(self, delay: float = 0.0) -> None:
        if self._settled:
            return
        self._settled = True
        self._record.envelope.attempts += 1
        self._record.durable_states[self._durable] = "ready"
        self._record.available_at[self._durable] = (
            time.monotonic() + max(0.0, float(delay))
        )
        self._bus._notify_new_event()

    async def send_to_dlq(self, error: str) -> None:
        if self._settled:
            return
        self._settled = True
        self._record.durable_states[self._durable] = "acked"
        await self._bus.publish_dlq(
            self._record.envelope.subject,
            copy.deepcopy(self._record.envelope.payload),
            error=error,
            attempts=self._record.envelope.attempts + 1,
        )


def _match_dlq_target(target: str, index_1based: int, env: EventEnvelope) -> bool:
    norm = target.strip()
    lower = norm.lower()
    if lower in ("todos", "all", "*"):
        return True
    if norm.isdigit() and int(norm) == index_1based:
        return True
    if lower.startswith("e") and lower[1:].isdigit() and int(lower[1:]) == index_1based:
        return True
    return bool(env.event_id == norm or env.event_id.startswith(norm))


class InMemoryEventBus(BaseEventBus):
    """Barramento completo em memória compatível com NatsJetStreamBus para testes."""

    def __init__(self) -> None:
        self._connected = False
        self._records: list[_InMemoryRecord] = []
        self._dedup_index: dict[str, str] = {}
        self._dlq: list[EventEnvelope] = []
        self._kv: dict[str, dict[str, str]] = {bucket: {} for bucket in ALL_BUCKETS}
        self._wakeup: asyncio.Event | None = None

    def _notify_new_event(self) -> None:
        if self._wakeup is not None:
            self._wakeup.set()

    async def connect(self) -> None:
        self._connected = True
        if self._wakeup is None:
            self._wakeup = asyncio.Event()

    async def close(self) -> None:
        self._connected = False

    async def ensure_topology(self) -> None:
        for bucket in ALL_BUCKETS:
            self._kv.setdefault(bucket, {})

    async def publish(
        self, subject: str, payload: dict[str, Any], dedup_key: str | None = None
    ) -> str:
        if dedup_key is not None and dedup_key in self._dedup_index:
            return self._dedup_index[dedup_key]

        event_id = uuid.uuid4().hex
        envelope = EventEnvelope(
            event_id=event_id,
            subject=subject,
            payload=copy.deepcopy(payload),
            created_at=utc_now_iso(),
            dedup_key=dedup_key,
        )
        self._records.append(_InMemoryRecord(envelope=envelope))
        if dedup_key is not None:
            self._dedup_index[dedup_key] = event_id
        self._notify_new_event()
        return event_id

    async def publish_dlq(
        self,
        original_subject: str,
        payload: dict[str, Any],
        error: str,
        attempts: int = 1,
    ) -> str:
        clean_subject = original_subject.removeprefix("dlq.")
        event_id = uuid.uuid4().hex
        envelope = EventEnvelope(
            event_id=event_id,
            subject=clean_subject,
            payload=copy.deepcopy(payload),
            created_at=utc_now_iso(),
            attempts=attempts,
            last_error=error,
        )
        self._dlq.append(envelope)
        return event_id

    def _collect_ready(self, subject: str, durable: str, batch: int) -> list[QueueMessage]:
        now = time.monotonic()
        collected: list[QueueMessage] = []
        for record in self._records:
            if len(collected) >= batch:
                break
            if not _subject_matches(subject, record.envelope.subject):
                continue
            state = record.durable_states.get(durable, "ready")
            if state != "ready":
                continue
            if record.available_at.get(durable, 0.0) > now:
                continue
            record.durable_states[durable] = "in_flight"
            collected.append(InMemoryQueueMessage(self, record, durable))
        return collected

    def _next_delay_for_subject(self, subject: str, durable: str) -> float | None:
        now = time.monotonic()
        earliest: float | None = None
        for record in self._records:
            if not _subject_matches(subject, record.envelope.subject):
                continue
            if record.durable_states.get(durable, "ready") != "ready":
                continue
            avail = record.available_at.get(durable, 0.0)
            if avail > now:
                wait = avail - now
                earliest = wait if earliest is None else min(earliest, wait)
        return earliest

    async def fetch_events(
        self, subject: str, durable: str, batch: int = 10, timeout: float = 1.0
    ) -> list[QueueMessage]:
        if batch <= 0:
            return []

        ready = self._collect_ready(subject, durable, batch)
        if ready or timeout <= 0:
            return ready

        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return []

            next_delayed = self._next_delay_for_subject(subject, durable)
            wait_for = remaining if next_delayed is None else min(remaining, next_delayed)

            if self._wakeup is None:
                self._wakeup = asyncio.Event()
            self._wakeup.clear()
            try:
                await asyncio.wait_for(self._wakeup.wait(), timeout=wait_for)
            except TimeoutError:
                pass

            ready = self._collect_ready(subject, durable, batch)
            if ready:
                return ready

    async def list_dlq(self, limit: int = 50) -> list[EventEnvelope]:
        if limit <= 0:
            return []
        return [copy.deepcopy(env) for env in self._dlq[:limit]]

    async def replay_dlq(self, target: str = "todos") -> int:
        if not self._dlq:
            return 0

        remaining: list[EventEnvelope] = []
        replayed = 0
        for idx, env in enumerate(self._dlq, start=1):
            if _match_dlq_target(target, idx, env):
                await self.publish(env.subject, env.payload, dedup_key=None)
                replayed += 1
            else:
                remaining.append(env)

        self._dlq = remaining
        return replayed

    async def kv_get(self, bucket: str, key: str) -> str | None:
        return self._kv.get(bucket, {}).get(key)

    async def kv_put(self, bucket: str, key: str, value: str) -> None:
        self._kv.setdefault(bucket, {})[key] = value

    async def kv_list(self, bucket: str) -> dict[str, str]:
        return dict(self._kv.get(bucket, {}))

    async def kv_delete(self, bucket: str, key: str) -> None:
        self._kv.get(bucket, {}).pop(key, None)
