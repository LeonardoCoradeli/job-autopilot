"""Camada de mensageria NATS JetStream e modelos de domínio."""

from __future__ import annotations

from job_autopilot.messaging.bus import (
    ALL_BUCKETS,
    BACKOFF_SECONDS,
    BUCKET_ACTIONS,
    BUCKET_BATCHES,
    BUCKET_NOTIF_BUFFER,
    BUCKET_STATE,
    BaseEventBus,
    EventBusProtocol,
    InMemoryEventBus,
    InMemoryQueueMessage,
    QueueMessage,
)
from job_autopilot.messaging.models import (
    EventEnvelope,
    NotificationItem,
    PendingAction,
    utc_now_iso,
)
from job_autopilot.messaging.nats_bus import NatsJetStreamBus, NatsQueueMessage

__all__ = [
    "ALL_BUCKETS",
    "BACKOFF_SECONDS",
    "BUCKET_ACTIONS",
    "BUCKET_BATCHES",
    "BUCKET_NOTIF_BUFFER",
    "BUCKET_STATE",
    "BaseEventBus",
    "EventBusProtocol",
    "EventEnvelope",
    "InMemoryEventBus",
    "InMemoryQueueMessage",
    "NatsJetStreamBus",
    "NatsQueueMessage",
    "NotificationItem",
    "PendingAction",
    "QueueMessage",
    "utc_now_iso",
]
