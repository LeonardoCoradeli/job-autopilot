"""Testes para Settings, modelos de mensageria, InMemoryEventBus e NatsJetStreamBus."""

from __future__ import annotations

import builtins
import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from job_autopilot.config import Settings
from job_autopilot.messaging import (
    BUCKET_ACTIONS,
    BUCKET_BATCHES,
    BUCKET_NOTIF_BUFFER,
    BUCKET_STATE,
    EventEnvelope,
    InMemoryEventBus,
    NatsJetStreamBus,
    NotificationItem,
    PendingAction,
)

_ENV_KEYS = (
    "PROJECT_DIR",
    "NATS_URL",
    "NATS_STREAM_EVENTS",
    "NATS_STREAM_DLQ",
    "TELEGRAM_BOT_TOKEN",
    "TELEGRAM_CHAT_ID",
    "TELEGRAM_NOTIFY_CHAT_ID",
    "NOTIFY_WINDOW_START",
    "NOTIFY_WINDOW_END",
    "NOTIFY_TZ",
    "FLUSH_INTERVAL_MINUTES",
    "ORGANIZADOR_DIR",
    "AGENT_PROVIDER",
    "AGY_PROJECT_NAME",
    "AGY_BIN",
    "AGY_TIMEOUT_SECONDS",
    "BRIDGE_CONVERSATION_ID",
    "AGENT_HTTP_URL",
    "AGENT_HTTP_API_KEY",
    "AGENT_HTTP_MODEL",
    "MAX_APPLICATIONS_PER_DAY",
)


class TestSettings(unittest.TestCase):
    def test_from_env_defaults_when_env_missing(self) -> None:
        clean_env = {k: v for k, v in os.environ.items() if k not in _ENV_KEYS}
        with tempfile.TemporaryDirectory() as tmpdir:
            missing_env = Path(tmpdir) / ".env"
            with patch.dict(os.environ, clean_env, clear=True):
                settings = Settings.from_env(missing_env)

        self.assertEqual(settings.project_dir, Path(tmpdir).resolve())
        self.assertEqual(settings.nats_url, "nats://127.0.0.1:4222")
        self.assertEqual(settings.nats_stream_events, "VAGAS_EVENTS")
        self.assertEqual(settings.nats_stream_dlq, "VAGAS_DLQ")
        self.assertEqual(settings.notify_window_start, "13:00")
        self.assertEqual(settings.notify_window_end, "22:00")
        self.assertEqual(settings.notify_tz, "America/Sao_Paulo")
        self.assertEqual(settings.flush_interval_minutes, 15)
        self.assertEqual(settings.agent_provider, "agy_cli")
        self.assertEqual(settings.agy_timeout_seconds, 180)
        self.assertEqual(settings.max_applications_per_day, 5)

    def test_from_env_reads_temp_dotenv_and_env_override(self) -> None:
        clean_env = {k: v for k, v in os.environ.items() if k not in _ENV_KEYS}
        with tempfile.TemporaryDirectory() as tmpdir:
            env_file = Path(tmpdir) / ".env"
            env_file.write_text(
                "\n".join(
                    [
                        "NATS_URL=nats://10.0.0.5:4222",
                        "TELEGRAM_BOT_TOKEN=tok-from-file",
                        "TELEGRAM_CHAT_ID=123456789",
                        "NOTIFY_WINDOW_START=14:00",
                        "NOTIFY_WINDOW_END=21:30",
                        "FLUSH_INTERVAL_MINUTES=30",
                        "AGENT_PROVIDER=http",
                        "MAX_APPLICATIONS_PER_DAY=8",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            with patch.dict(
                os.environ,
                {**clean_env, "TELEGRAM_BOT_TOKEN": "tok-from-env"},
                clear=True,
            ):
                settings = Settings.from_env(env_file)

        self.assertEqual(settings.nats_url, "nats://10.0.0.5:4222")
        self.assertEqual(settings.telegram_bot_token, "tok-from-env")
        self.assertEqual(settings.telegram_chat_id, "123456789")
        self.assertEqual(settings.telegram_notify_chat_id, "123456789")
        self.assertEqual(settings.notify_window_start, "14:00")
        self.assertEqual(settings.notify_window_end, "21:30")
        self.assertEqual(settings.flush_interval_minutes, 30)
        self.assertEqual(settings.agent_provider, "http")
        self.assertEqual(settings.max_applications_per_day, 8)


class TestModels(unittest.TestCase):
    def test_event_envelope_roundtrip(self) -> None:
        env = EventEnvelope(
            event_id="evt-1",
            subject="vagas.notify.email",
            payload={"from": "rh@empresa.com", "nested": {"ok": True}},
            created_at="2026-12-22T15:00:00+00:00",
            attempts=2,
            max_attempts=5,
            last_error="timeout",
            dedup_key="msg-123",
        )
        restored = EventEnvelope.from_json(env.to_json())
        self.assertEqual(restored, env)
        self.assertEqual(EventEnvelope.from_dict(env.to_dict()), env)

    def test_notification_item_roundtrip(self) -> None:
        item = NotificationItem(
            id="notif-1",
            category="vaga",
            title="Dev Python Júnior",
            body="100% Remoto — Score 88",
            priority="high",
            action_short_id="A1",
            batch_id="L1",
            created_at="2026-12-22T15:05:00+00:00",
        )
        restored = NotificationItem.from_json(item.to_json().encode("utf-8"))
        self.assertEqual(restored, item)
        self.assertEqual(NotificationItem.from_dict(item.to_dict()), item)

    def test_pending_action_roundtrip(self) -> None:
        action = PendingAction(
            short_id="A1",
            source="github_br",
            channel="gh_comment",
            target="backend-br/vagas#999",
            company="Acme Tech",
            title="Pessoa Desenvolvedora Backend Python",
            dedup_key="gh:999",
            batch_id="L1",
            url="https://github.com/backend-br/vagas/issues/999",
            score=91.5,
            matches=["Python", "FastAPI", "PostgreSQL"],
            gaps=["Kubernetes"],
            alerts=[],
            cv_path="/tmp/cv.pdf",
            draft_subject="Candidatura Backend Python",
            draft_body="Olá, tenho interesse na vaga.",
            status="PENDING_APPROVAL",
            created_at="2026-12-22T15:00:00+00:00",
            updated_at="2026-12-22T15:00:00+00:00",
        )
        restored = PendingAction.from_json(action.to_json())
        self.assertEqual(restored, action)
        self.assertEqual(PendingAction.from_dict(action.to_dict()), action)


class TestInMemoryEventBus(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.bus = InMemoryEventBus()
        await self.bus.connect()
        await self.bus.ensure_topology()

    async def asyncTearDown(self) -> None:
        await self.bus.close()

    async def test_publish_dedup_fetch_and_ack(self) -> None:
        id1 = await self.bus.publish(
            "vagas.notify.opportunity",
            {"title": "Backend Python"},
            dedup_key="vaga-1",
        )
        id2 = await self.bus.publish(
            "vagas.notify.opportunity",
            {"title": "Backend Python Duplicada"},
            dedup_key="vaga-1",
        )
        self.assertEqual(id1, id2)

        msgs = await self.bus.fetch_events("vagas.notify.*", durable="worker-1", batch=10, timeout=0.1)
        self.assertEqual(len(msgs), 1)
        self.assertEqual(msgs[0].envelope.event_id, id1)
        self.assertEqual(msgs[0].envelope.payload, {"title": "Backend Python"})

        await msgs[0].ack()
        msgs_after = await self.bus.fetch_events(
            "vagas.notify.*", durable="worker-1", batch=10, timeout=0.02
        )
        self.assertEqual(msgs_after, [])

    async def test_nak_with_delay_requeues_message(self) -> None:
        await self.bus.publish("vagas.dispatch.requested", {"action_short_id": "A1"})
        msgs = await self.bus.fetch_events(
            "vagas.dispatch.requested", durable="dispatcher", batch=1, timeout=0.1
        )
        self.assertEqual(len(msgs), 1)
        self.assertEqual(msgs[0].envelope.attempts, 0)

        await msgs[0].nak(delay=0.06)

        too_soon = await self.bus.fetch_events(
            "vagas.dispatch.requested", durable="dispatcher", batch=1, timeout=0.01
        )
        self.assertEqual(too_soon, [])

        redelivered = await self.bus.fetch_events(
            "vagas.dispatch.requested", durable="dispatcher", batch=1, timeout=0.3
        )
        self.assertEqual(len(redelivered), 1)
        self.assertEqual(redelivered[0].envelope.attempts, 1)
        await redelivered[0].ack()

    async def test_dlq_list_and_replay_modes(self) -> None:
        await self.bus.publish("vagas.dispatch.requested", {"id": "first"})
        await self.bus.publish("vagas.notify.email", {"id": "second"})
        await self.bus.publish("vagas.notify.opportunity", {"id": "third"})

        msgs = await self.bus.fetch_events("vagas.>", durable="dlq-tester", batch=10, timeout=0.1)
        self.assertEqual(len(msgs), 3)
        for idx, msg in enumerate(msgs, start=1):
            await msg.send_to_dlq(f"erro-{idx}")

        dlq_items = await self.bus.list_dlq()
        self.assertEqual(len(dlq_items), 3)
        self.assertEqual(dlq_items[0].last_error, "erro-1")

        # Replay por "E1" (primeiro item)
        replayed_e1 = await self.bus.replay_dlq("E1")
        self.assertEqual(replayed_e1, 1)
        remaining = await self.bus.list_dlq()
        self.assertEqual(len(remaining), 2)

        # Replay por event_id do primeiro restante
        target_id = remaining[0].event_id
        replayed_id = await self.bus.replay_dlq(target_id)
        self.assertEqual(replayed_id, 1)
        self.assertEqual(len(await self.bus.list_dlq()), 1)

        # Replay "todos"
        replayed_all = await self.bus.replay_dlq("todos")
        self.assertEqual(replayed_all, 1)
        self.assertEqual(await self.bus.list_dlq(), [])

        # Verifica que os 3 eventos voltaram para a fila
        requeued = await self.bus.fetch_events("vagas.>", durable="dlq-tester", batch=10, timeout=0.1)
        self.assertEqual(len(requeued), 3)

    async def test_actions_sequential_dedup_and_batches(self) -> None:
        a1 = await self.bus.add_pending_action(
            PendingAction(
                short_id="",
                source="github",
                channel="gh",
                target="org/repo#1",
                company="Empresa 1",
                title="Dev Python",
                dedup_key="dedup-1",
            )
        )
        a1_dup = await self.bus.add_pending_action(
            PendingAction(
                short_id="",
                source="github",
                channel="gh",
                target="org/repo#1",
                company="Empresa 1",
                title="Dev Python Dup",
                dedup_key="dedup-1",
            )
        )
        a2 = await self.bus.add_pending_action(
            PendingAction(
                short_id="",
                source="email",
                channel="smtp",
                target="rh@emp2.com",
                company="Empresa 2",
                title="Dev .NET",
                dedup_key="dedup-2",
            )
        )
        a3 = await self.bus.add_pending_action(
            PendingAction(
                short_id="",
                source="github",
                channel="gh",
                target="org/repo#3",
                company="Empresa 3",
                title="Dev TS",
            )
        )

        self.assertEqual(a1.short_id, "A1")
        self.assertEqual(a1_dup.short_id, "A1")
        self.assertEqual(a2.short_id, "A2")
        self.assertEqual(a3.short_id, "A3")

        batch_id = await self.bus.create_batch(["A1", "A2"])
        self.assertEqual(batch_id, "L1")
        self.assertIn("L1", await self.bus.kv_list(BUCKET_BATCHES))

        a1_loaded = await self.bus.get_action("A1")
        a2_loaded = await self.bus.get_action("A2")
        a3_loaded = await self.bus.get_action("A3")
        self.assertIsNotNone(a1_loaded)
        self.assertIsNotNone(a2_loaded)
        self.assertIsNotNone(a3_loaded)
        assert a1_loaded and a2_loaded and a3_loaded
        self.assertEqual(a1_loaded.batch_id, "L1")
        self.assertEqual(a2_loaded.batch_id, "L1")
        self.assertIsNone(a3_loaded.batch_id)

        batch_actions = await self.bus.list_actions(batch_id="L1")
        self.assertEqual([a.short_id for a in batch_actions], ["A1", "A2"])

    async def test_notifications_buffer_and_stats(self) -> None:
        await self.bus.add_pending_action(
            PendingAction(
                short_id="",
                source="github",
                channel="gh",
                target="org/repo#10",
                company="Acme",
                title="Backend",
            )
        )
        await self.bus.create_batch(["A1"])

        n1_id = await self.bus.enqueue_notification(
            NotificationItem(
                id="n1",
                category="vaga",
                title="Nova vaga Acme",
                body="Remoto",
                action_short_id="A1",
                created_at="2026-12-22T12:00:00+00:00",
            )
        )
        n2_id = await self.bus.enqueue_notification(
            NotificationItem(
                id="n2",
                category="email",
                title="Retorno RH",
                body="Entrevista amanhã",
                created_at="2026-12-22T12:01:00+00:00",
            )
        )
        self.assertEqual(n1_id, "n1")
        self.assertEqual(n2_id, "n2")

        buffered = await self.bus.list_buffered_notifications()
        self.assertEqual([item.id for item in buffered], ["n1", "n2"])

        await self.bus.publish_dlq("vagas.dispatch.requested", {"x": 1}, "falha teste", 2)
        stats = await self.bus.get_stats()
        self.assertEqual(stats["actions_total"], 1)
        self.assertEqual(stats["pending_actions"], 1)
        self.assertEqual(stats["batches_total"], 1)
        self.assertEqual(stats["buffered_notifications"], 2)
        self.assertEqual(stats["dlq_count"], 1)
        self.assertIn(BUCKET_STATE, (BUCKET_STATE, BUCKET_ACTIONS, BUCKET_NOTIF_BUFFER))

        await self.bus.remove_buffered_notifications(["n1"])
        remaining = await self.bus.list_buffered_notifications()
        self.assertEqual([item.id for item in remaining], ["n2"])


class TestNatsJetStreamBus(unittest.IsolatedAsyncioTestCase):
    def test_instantiation_and_from_settings(self) -> None:
        settings = Settings(
            nats_url="nats://192.168.1.50:4222",
            nats_stream_events="CUSTOM_EVENTS",
            nats_stream_dlq="CUSTOM_DLQ",
        )
        bus = NatsJetStreamBus.from_settings(settings)
        self.assertEqual(bus.nats_url, "nats://192.168.1.50:4222")
        self.assertEqual(bus.stream_events, "CUSTOM_EVENTS")
        self.assertEqual(bus.stream_dlq, "CUSTOM_DLQ")

    async def test_connect_fails_gracefully_when_nats_not_installed(self) -> None:
        bus = NatsJetStreamBus()
        real_import = builtins.__import__

        def fake_import(name: str, *args: object, **kwargs: object) -> object:
            if name == "nats" or name.startswith("nats."):
                raise ImportError("No module named 'nats'")
            return real_import(name, *args, **kwargs)

        with patch.object(builtins, "__import__", side_effect=fake_import):
            with self.assertRaises(RuntimeError) as ctx:
                await bus.connect()
        self.assertIn("nats-py", str(ctx.exception))

    async def test_connect_and_publish_with_mocked_nats(self) -> None:
        mock_js = MagicMock()
        mock_js.publish = AsyncMock()
        mock_nc = MagicMock()
        mock_nc.jetstream.return_value = mock_js
        mock_nc.drain = AsyncMock()

        mock_nats_mod = types.ModuleType("nats")
        mock_nats_mod.connect = AsyncMock(return_value=mock_nc)  # type: ignore[attr-defined]
        mock_nats_errors = types.ModuleType("nats.errors")
        mock_nats_errors.TimeoutError = TimeoutError  # type: ignore[attr-defined]
        mock_nats_js = types.ModuleType("nats.js")
        mock_nats_js_api = types.ModuleType("nats.js.api")
        mock_nats_js_errors = types.ModuleType("nats.js.errors")

        fake_modules = {
            "nats": mock_nats_mod,
            "nats.errors": mock_nats_errors,
            "nats.js": mock_nats_js,
            "nats.js.api": mock_nats_js_api,
            "nats.js.errors": mock_nats_js_errors,
        }

        bus = NatsJetStreamBus("nats://127.0.0.1:4222")
        with patch.dict(sys.modules, fake_modules):
            await bus.connect()

        mock_nats_mod.connect.assert_awaited_once_with("nats://127.0.0.1:4222")
        event_id = await bus.publish("vagas.notify.email", {"ok": True}, dedup_key="k1")
        self.assertTrue(event_id)
        mock_js.publish.assert_awaited_once()
        await bus.close()
        mock_nc.drain.assert_awaited_once()

    def test_sanitize_kv_key(self) -> None:
        from job_autopilot.messaging.nats_bus import sanitize_kv_key

        self.assertEqual(
            sanitize_kv_key("gmail_last_uid:[Gmail]/All Mail"),
            "gmail_last_uid_Gmail_/All_Mail",
        )
        self.assertEqual(sanitize_kv_key("seen_email:abc123"), "seen_email_abc123")


if __name__ == "__main__":
    unittest.main()
