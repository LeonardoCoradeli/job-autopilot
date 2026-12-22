"""Implementação NATS JetStream do barramento de eventos e KV."""

from __future__ import annotations

import asyncio
import json
import re
import uuid
from typing import TYPE_CHECKING, Any, Optional

from job_autopilot.messaging.bus import (
    ALL_BUCKETS,
    BaseEventBus,
    QueueMessage,
    _match_dlq_target,
)
from job_autopilot.messaging.models import EventEnvelope, utc_now_iso

if TYPE_CHECKING:
    from job_autopilot.config import Settings


_KV_INVALID_CHARS_RE = re.compile(r"[^-/_=.a-zA-Z0-9]+")


def sanitize_kv_key(key: str) -> str:
    """Normaliza chaves para o conjunto permitido no NATS JetStream KV ([-/_=.a-zA-Z0-9])."""
    cleaned = _KV_INVALID_CHARS_RE.sub("_", str(key or "").strip())
    while ".." in cleaned:
        cleaned = cleaned.replace("..", ".")
    cleaned = cleaned.strip(".")
    return cleaned or "key"


def _import_nats() -> tuple[Any, Any, Any]:
    """Importação lazy de nats-py para permitir uso sem dependência em testes."""
    try:
        import nats
        from nats.errors import TimeoutError as NatsTimeoutError
        from nats.js import api as js_api
        from nats.js import errors as js_errors
    except ImportError as exc:
        raise RuntimeError(
            "Dependência 'nats-py' não instalada. "
            "Instale com `pip install nats-py` para usar NatsJetStreamBus."
        ) from exc
    return nats, js_api, (js_errors, NatsTimeoutError)


class NatsQueueMessage(QueueMessage):
    """Wrapper de mensagem JetStream expondo EventEnvelope e ack/nak/dlq."""

    def __init__(
        self,
        msg: Any,
        envelope: EventEnvelope,
        bus: NatsJetStreamBus,
    ) -> None:
        self._msg = msg
        self._envelope = envelope
        self._bus = bus
        self._settled = False

    @property
    def envelope(self) -> EventEnvelope:
        return self._envelope

    async def ack(self) -> None:
        if self._settled:
            return
        self._settled = True
        await self._msg.ack()

    async def nak(self, delay: float = 0.0) -> None:
        if self._settled:
            return
        self._settled = True
        if delay > 0:
            await self._msg.nak(delay=delay)
        else:
            await self._msg.nak()

    async def send_to_dlq(self, error: str) -> None:
        if self._settled:
            return
        self._settled = True
        await self._bus.publish_dlq(
            self._envelope.subject,
            self._envelope.payload,
            error=error,
            attempts=self._envelope.attempts + 1,
        )
        await self._msg.ack()


class NatsJetStreamBus(BaseEventBus):
    """Barramento de eventos durável apoiado em NATS JetStream + KeyValue."""

    def __init__(
        self,
        nats_url: str = "nats://127.0.0.1:4222",
        stream_events: str = "VAGAS_EVENTS",
        stream_dlq: str = "VAGAS_DLQ",
    ) -> None:
        self.nats_url = nats_url
        self.stream_events = stream_events
        self.stream_dlq = stream_dlq

        self._nc: Any = None
        self._js: Any = None
        self._js_api: Any = None
        self._js_errors: Any = None
        self._nats_timeout_error: Any = None
        self._kv_buckets: dict[str, Any] = {}
        self._subs: dict[tuple[str, str], Any] = {}

    @classmethod
    def from_settings(cls, settings: Settings) -> NatsJetStreamBus:
        """Constrói NatsJetStreamBus a partir de Settings."""
        return cls(
            nats_url=settings.nats_url,
            stream_events=settings.nats_stream_events,
            stream_dlq=settings.nats_stream_dlq,
        )

    def _require_js(self) -> Any:
        if self._js is None:
            raise RuntimeError(
                "NatsJetStreamBus não conectado. Execute `await bus.connect()` primeiro."
            )
        return self._js

    async def connect(self) -> None:
        if self._nc is not None and self._js is not None:
            return
        nats, js_api, (js_errors, nats_timeout_error) = _import_nats()
        self._js_api = js_api
        self._js_errors = js_errors
        self._nats_timeout_error = nats_timeout_error
        self._nc = await nats.connect(self.nats_url)
        self._js = self._nc.jetstream()

    async def close(self) -> None:
        self._subs.clear()
        self._kv_buckets.clear()
        if self._nc is not None:
            try:
                await self._nc.drain()
            except Exception:
                await self._nc.close()
        self._nc = None
        self._js = None

    async def _ensure_stream(self, config: Any) -> None:
        js = self._require_js()
        not_found = self._js_errors.NotFoundError
        try:
            await js.stream_info(config.name)
            await js.update_stream(config)
        except not_found:
            await js.add_stream(config)

    async def _ensure_kv_bucket(self, bucket: str) -> Any:
        if bucket in self._kv_buckets:
            return self._kv_buckets[bucket]

        js = self._require_js()
        js_api = self._js_api
        not_found = (self._js_errors.BucketNotFoundError, self._js_errors.NotFoundError)
        try:
            kv = await js.key_value(bucket)
        except not_found:
            kv = await js.create_key_value(
                js_api.KeyValueConfig(
                    bucket=bucket,
                    history=1,
                    storage=js_api.StorageType.FILE,
                )
            )
        self._kv_buckets[bucket] = kv
        return kv

    async def ensure_topology(self) -> None:
        self._require_js()
        js_api = self._js_api

        events_cfg = js_api.StreamConfig(
            name=self.stream_events,
            subjects=["vagas.>"],
            storage=js_api.StorageType.FILE,
            retention=js_api.RetentionPolicy.LIMITS,
            duplicate_window=300,
        )
        dlq_cfg = js_api.StreamConfig(
            name=self.stream_dlq,
            subjects=["dlq.>"],
            storage=js_api.StorageType.FILE,
            retention=js_api.RetentionPolicy.LIMITS,
        )

        await self._ensure_stream(events_cfg)
        await self._ensure_stream(dlq_cfg)
        for bucket in ALL_BUCKETS:
            await self._ensure_kv_bucket(bucket)

    async def publish(
        self, subject: str, payload: dict[str, Any], dedup_key: Optional[str] = None
    ) -> str:
        js = self._require_js()
        envelope = EventEnvelope(
            event_id=uuid.uuid4().hex,
            subject=subject,
            payload=payload,
            created_at=utc_now_iso(),
            dedup_key=dedup_key,
        )
        headers = {"Nats-Msg-Id": dedup_key} if dedup_key else None
        await js.publish(
            subject,
            envelope.to_json().encode("utf-8"),
            headers=headers,
        )
        return envelope.event_id

    async def publish_dlq(
        self,
        original_subject: str,
        payload: dict[str, Any],
        error: str,
        attempts: int = 1,
    ) -> str:
        js = self._require_js()
        clean_subject = original_subject.removeprefix("dlq.")
        dlq_subject = f"dlq.{clean_subject}"
        envelope = EventEnvelope(
            event_id=uuid.uuid4().hex,
            subject=clean_subject,
            payload=payload,
            created_at=utc_now_iso(),
            attempts=attempts,
            last_error=error,
        )
        await js.publish(dlq_subject, envelope.to_json().encode("utf-8"))
        return envelope.event_id

    async def fetch_events(
        self, subject: str, durable: str, batch: int = 10, timeout: float = 1.0
    ) -> list[QueueMessage]:
        js = self._require_js()
        if batch <= 0:
            return []

        key = (subject, durable)
        sub = self._subs.get(key)
        if sub is None:
            sub = await js.pull_subscribe(subject, durable=durable)
            self._subs[key] = sub

        try:
            msgs = await sub.fetch(batch=batch, timeout=timeout)
        except (self._nats_timeout_error, asyncio.TimeoutError, TimeoutError):
            return []

        result: list[QueueMessage] = []
        for msg in msgs:
            envelope = EventEnvelope.from_json(msg.data)
            meta = getattr(msg, "metadata", None)
            num_delivered = getattr(meta, "num_delivered", 1) if meta is not None else 1
            if num_delivered > 1:
                envelope.attempts = max(envelope.attempts, int(num_delivered) - 1)
            result.append(NatsQueueMessage(msg=msg, envelope=envelope, bus=self))
        return result

    async def _read_dlq_messages(self, limit: int) -> list[tuple[Optional[int], EventEnvelope]]:
        js = self._require_js()
        if limit <= 0:
            return []

        try:
            info = await js.stream_info(self.stream_dlq)
        except self._js_errors.NotFoundError:
            return []

        if info.state.messages == 0:
            return []

        target_count = min(limit, int(info.state.messages))
        sub = await js.pull_subscribe("dlq.>", durable=None, stream=self.stream_dlq)
        items: list[tuple[Optional[int], EventEnvelope]] = []
        try:
            while len(items) < target_count:
                remaining = target_count - len(items)
                try:
                    msgs = await sub.fetch(batch=min(remaining, 50), timeout=0.5)
                except (self._nats_timeout_error, asyncio.TimeoutError, TimeoutError):
                    break
                if not msgs:
                    break
                for msg in msgs:
                    try:
                        env = EventEnvelope.from_json(msg.data)
                    except (ValueError, KeyError, json.JSONDecodeError):
                        continue
                    meta = getattr(msg, "metadata", None)
                    seq_obj = getattr(meta, "sequence", None) if meta is not None else None
                    seq = getattr(seq_obj, "stream", None) if seq_obj is not None else None
                    items.append((int(seq) if seq is not None else None, env))
        finally:
            try:
                await sub.unsubscribe()
            except Exception:
                pass

        return items

    async def list_dlq(self, limit: int = 50) -> list[EventEnvelope]:
        entries = await self._read_dlq_messages(limit=limit)
        return [env for _, env in entries]

    async def replay_dlq(self, target: str = "todos") -> int:
        js = self._require_js()
        entries = await self._read_dlq_messages(limit=1000)
        if not entries:
            return 0

        replayed = 0
        for idx, (seq, env) in enumerate(entries, start=1):
            if not _match_dlq_target(target, idx, env):
                continue
            await self.publish(env.subject, env.payload, dedup_key=None)
            if seq is not None:
                try:
                    await js.delete_msg(self.stream_dlq, seq)
                except self._js_errors.NotFoundError:
                    pass
            replayed += 1

        return replayed

    async def kv_get(self, bucket: str, key: str) -> Optional[str]:
        kv = await self._ensure_kv_bucket(bucket)
        safe_key = sanitize_kv_key(key)
        not_found = (self._js_errors.KeyNotFoundError, self._js_errors.KeyDeletedError)
        try:
            entry = await kv.get(safe_key)
        except not_found:
            return None
        if entry.value is None:
            return None
        return entry.value.decode("utf-8")

    async def kv_put(self, bucket: str, key: str, value: str) -> None:
        kv = await self._ensure_kv_bucket(bucket)
        await kv.put(sanitize_kv_key(key), value.encode("utf-8"))

    async def kv_list(self, bucket: str) -> dict[str, str]:
        kv = await self._ensure_kv_bucket(bucket)
        try:
            keys = await kv.keys()
        except self._js_errors.NoKeysError:
            return {}

        result: dict[str, str] = {}
        for key in keys:
            val = await self.kv_get(bucket, key)
            if val is not None:
                result[key] = val
        return result

    async def kv_delete(self, bucket: str, key: str) -> None:
        kv = await self._ensure_kv_bucket(bucket)
        safe_key = sanitize_kv_key(key)
        not_found = (self._js_errors.KeyNotFoundError, self._js_errors.KeyDeletedError)
        try:
            await kv.delete(safe_key)
        except not_found:
            pass
