"""Testes para TelegramClient/split_message, digest e CommandRouter."""

from __future__ import annotations

import unittest
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch
from zoneinfo import ZoneInfo

from job_autopilot.agent.provider import AgentProvider, AgentReply
from job_autopilot.bridge import (
    CommandRouter,
    TelegramClient,
    TelegramError,
    flush_digest,
    is_within_notify_window,
    split_message,
)
from job_autopilot.bridge.formatting import markdown_to_telegram_html
from job_autopilot.config import Settings
from job_autopilot.messaging import (
    BUCKET_STATE,
    InMemoryEventBus,
    NotificationItem,
    PendingAction,
)

SAO_PAULO = ZoneInfo("America/Sao_Paulo")


class FakeTelegram:
    def __init__(self, should_fail: bool = False) -> None:
        self.should_fail = should_fail
        self.sent: list[tuple[str | int, str, dict | None, str | None]] = []

    async def send_message(
        self,
        chat_id: str | int,
        text: str,
        reply_markup: dict | None = None,
        parse_mode: str | None = None,
    ) -> list[dict]:
        if self.should_fail:
            raise RuntimeError("Telegram indisponível")
        self.sent.append((chat_id, text, reply_markup, parse_mode))
        return [{"message_id": len(self.sent)}]


class FakeAgent(AgentProvider):
    def __init__(self, replies: list[AgentReply] | None = None) -> None:
        self.calls: list[tuple[str, str | None]] = []
        self._replies = list(replies or [AgentReply(text="Resposta do agente", conversation_id="conv-1")])

    async def ask(
        self, prompt: str, conversation_id: str | None = None
    ) -> AgentReply:
        self.calls.append((prompt, conversation_id))
        if self._replies:
            return self._replies.pop(0)
        return AgentReply(text="Ok", conversation_id=conversation_id)


class TestSplitMessage(unittest.TestCase):
    def test_split_long_message_preserves_all_text(self) -> None:
        lines = [f"Linha {i:03d}: " + ("x" * 60) for i in range(120)]
        original = "\n".join(lines)
        self.assertGreater(len(original), 3800)

        chunks = split_message(original, limit=3800)
        self.assertGreater(len(chunks), 1)
        self.assertTrue(all(len(c) <= 3800 for c in chunks))
        self.assertEqual("".join(chunks), original)

    def test_split_message_without_spaces_preserves_all_text(self) -> None:
        original = "A" * 8000
        chunks = split_message(original, limit=3800)
        self.assertEqual([len(c) for c in chunks], [3800, 3800, 400])
        self.assertEqual("".join(chunks), original)


class TestNotifyWindow(unittest.TestCase):
    def test_window_boundaries_sao_paulo(self) -> None:
        t_1259 = datetime(2026, 12, 22, 12, 59, tzinfo=SAO_PAULO)
        t_1300 = datetime(2026, 12, 22, 13, 0, tzinfo=SAO_PAULO)
        t_2159 = datetime(2026, 12, 22, 21, 59, tzinfo=SAO_PAULO)
        t_2200 = datetime(2026, 12, 22, 22, 0, tzinfo=SAO_PAULO)

        self.assertFalse(is_within_notify_window(t_1259))
        self.assertTrue(is_within_notify_window(t_1300))
        self.assertTrue(is_within_notify_window(t_2159))
        self.assertFalse(is_within_notify_window(t_2200))


class TestFlushDigest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.bus = InMemoryEventBus()
        await self.bus.connect()
        await self.bus.ensure_topology()
        self.settings = Settings(
            telegram_bot_token="fake-token",
            telegram_chat_id="1001",
            telegram_notify_chat_id="-100999",
            notify_window_start="13:00",
            notify_window_end="22:00",
            notify_tz="America/Sao_Paulo",
        )

    async def _seed_actions_and_notifications(self) -> None:
        await self.bus.add_pending_action(
            PendingAction(
                short_id="",
                source="github",
                channel="gh",
                target="backend-br/vagas#1",
                company="Empresa A",
                title="Dev Python",
            )
        )
        await self.bus.add_pending_action(
            PendingAction(
                short_id="",
                source="email",
                channel="smtp",
                target="rh@empresab.com",
                company="Empresa B",
                title="Retorno Entrevista",
            )
        )
        await self.bus.enqueue_notification(
            NotificationItem(
                id="n1",
                category="vaga",
                title="Dev Python @ Empresa A",
                body="Remoto",
                action_short_id="A1",
                created_at="2026-12-22T11:00:00+00:00",
            )
        )
        await self.bus.enqueue_notification(
            NotificationItem(
                id="n2",
                category="email",
                title="Convite @ Empresa B",
                body="Responder horário",
                action_short_id="A2",
                created_at="2026-12-22T11:05:00+00:00",
            )
        )

    async def test_retains_notifications_outside_window(self) -> None:
        await self._seed_actions_and_notifications()
        tg = FakeTelegram()
        outside = datetime(2026, 12, 22, 12, 59, tzinfo=SAO_PAULO)

        res = await flush_digest(self.bus, tg, self.settings, force=False, now=outside)  # type: ignore[arg-type]
        self.assertEqual(res["flushed"], 0)
        self.assertEqual(res["deferred"], 2)
        self.assertEqual(res["reason"], "quiet_hours")
        self.assertEqual(tg.sent, [])
        self.assertEqual(len(await self.bus.list_buffered_notifications()), 2)

    async def test_flushes_inside_window_and_creates_batch_l1(self) -> None:
        await self._seed_actions_and_notifications()
        tg = FakeTelegram()
        inside = datetime(2026, 12, 22, 13, 0, tzinfo=SAO_PAULO)

        res = await flush_digest(self.bus, tg, self.settings, force=False, now=inside)  # type: ignore[arg-type]
        self.assertEqual(res["flushed"], 2)
        self.assertEqual(res["messages_sent"], 2)
        self.assertEqual(res["batch_ids"], ["L1", "L2"])
        self.assertEqual(len(tg.sent), 2)

        chat_id_other, text_other, _, parse_mode_other = tg.sent[0]
        chat_id_jobs, text_jobs, _, parse_mode_jobs = tg.sent[1]
        self.assertEqual(chat_id_other, "-100999")
        self.assertEqual(chat_id_jobs, "-100999")
        self.assertEqual(parse_mode_other, "HTML")
        self.assertEqual(parse_mode_jobs, "HTML")
        self.assertIn("Lote L1", text_other)
        self.assertIn("<b>A2</b>", text_other)
        self.assertIn("Lote L2", text_jobs)
        self.assertIn("<b>A1</b>", text_jobs)
        self.assertEqual(await self.bus.list_buffered_notifications(), [])
        self.assertIsNotNone(await self.bus.kv_get(BUCKET_STATE, "last_flush_at"))

    async def test_flush_splits_five_jobs_into_l1_and_l2(self) -> None:
        for idx in range(1, 6):
            await self.bus.add_pending_action(
                PendingAction(
                    short_id="",
                    source="github",
                    channel="gh",
                    target=f"backend-br/vagas#{idx}",
                    company=f"Empresa {idx}",
                    title=f"Dev Python {idx}",
                )
            )
            await self.bus.enqueue_notification(
                NotificationItem(
                    id=f"job-{idx}",
                    category="vaga",
                    title=f"Dev Python {idx} @ Empresa {idx}",
                    body="Remoto",
                    action_short_id=f"A{idx}",
                    created_at=f"2026-12-22T11:0{idx}:00+00:00",
                )
            )

        tg = FakeTelegram()
        inside = datetime(2026, 12, 22, 13, 0, tzinfo=SAO_PAULO)

        res = await flush_digest(self.bus, tg, self.settings, force=False, now=inside)  # type: ignore[arg-type]
        self.assertEqual(res["flushed"], 5)
        self.assertEqual(res["batch_ids"], ["L1", "L2"])
        self.assertEqual(len(tg.sent), 2)

        chat_1, text_1, _, parse_mode_1 = tg.sent[0]
        chat_2, text_2, _, parse_mode_2 = tg.sent[1]
        self.assertEqual(chat_1, "-100999")
        self.assertEqual(chat_2, "-100999")
        self.assertEqual(parse_mode_1, "HTML")
        self.assertEqual(parse_mode_2, "HTML")
        self.assertIn("SIM L1", text_1)
        self.assertIn("SIM L2", text_2)

        l1_actions = await self.bus.list_actions(batch_id="L1")
        l2_actions = await self.bus.list_actions(batch_id="L2")
        self.assertEqual([a.short_id for a in l1_actions], ["A1", "A2", "A3"])
        self.assertEqual([a.short_id for a in l2_actions], ["A4", "A5"])

    async def test_force_flushes_outside_window(self) -> None:
        await self._seed_actions_and_notifications()
        tg = FakeTelegram()
        outside = datetime(2026, 12, 22, 10, 0, tzinfo=SAO_PAULO)

        res = await flush_digest(self.bus, tg, self.settings, force=True, now=outside)  # type: ignore[arg-type]
        self.assertEqual(res["flushed"], 2)
        self.assertEqual(res["batch_ids"], ["L1", "L2"])
        self.assertEqual(len(tg.sent), 2)
        self.assertTrue(all(sent[3] == "HTML" for sent in tg.sent))

    async def test_send_exception_publishes_to_dlq(self) -> None:
        await self._seed_actions_and_notifications()
        tg = FakeTelegram(should_fail=True)
        inside = datetime(2026, 12, 22, 14, 0, tzinfo=SAO_PAULO)

        res = await flush_digest(self.bus, tg, self.settings, force=False, now=inside)  # type: ignore[arg-type]
        self.assertEqual(res["flushed"], 0)
        self.assertTrue(res["dlq"])

        dlq_items = await self.bus.list_dlq()
        self.assertEqual(len(dlq_items), 2)
        self.assertTrue(all(item.subject == "vagas.notify.digest" for item in dlq_items))
        self.assertTrue(all("Telegram indisponível" in item.last_error for item in dlq_items))


class TestCommandRouter(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.bus = InMemoryEventBus()
        await self.bus.connect()
        await self.bus.ensure_topology()
        self.settings = Settings(
            telegram_bot_token="fake-token",
            telegram_chat_id="1001",
            telegram_notify_chat_id="-100999",
            notify_window_start="13:00",
            notify_window_end="22:00",
            notify_tz="America/Sao_Paulo",
        )
        self.agent = FakeAgent()
        self.router = CommandRouter(self.bus, self.settings, self.agent)

    async def _seed_three_actions_and_batch_l1(self) -> None:
        for idx in (1, 2, 3):
            await self.bus.add_pending_action(
                PendingAction(
                    short_id="",
                    source="github",
                    channel="gh",
                    target=f"org/repo#{idx}",
                    company=f"Empresa {idx}",
                    title=f"Vaga {idx}",
                    score=80.0 + idx,
                    matches=["Python"],
                    gaps=["Go"],
                    draft_body=f"Rascunho {idx}",
                )
            )
        await self.bus.create_batch(["A1", "A2"])

    async def test_unauthorized_chat_rejected_silently(self) -> None:
        self.assertFalse(self.router.is_allowed("9999"))
        reply, markup = await self.router.handle_message("9999", "/status")
        self.assertEqual(reply, "")
        self.assertIsNone(markup)

        toast, cb_reply = await self.router.handle_callback("9999", "view:A1")
        self.assertEqual(toast, "")
        self.assertEqual(cb_reply, "")
        self.assertEqual(self.agent.calls, [])

    async def test_basic_commands_start_ajuda_status_fila_erros_reprocessar(self) -> None:
        await self._seed_three_actions_and_batch_l1()
        await self.bus.publish_dlq("vagas.dispatch.requested", {"action_short_id": "A1"}, "SMTP 500", 3)

        start_txt, _ = await self.router.handle_message("1001", "/start")
        ajuda_txt, _ = await self.router.handle_message("1001", "/ajuda")
        self.assertIn("Comandos disponíveis", start_txt)
        self.assertEqual(start_txt, ajuda_txt)

        status_txt, _ = await self.router.handle_message("1001", "/status")
        self.assertIn("Status do Job Autopilot", status_txt)
        self.assertIn("Ações pendentes: 3", status_txt)
        self.assertIn("/detalhes", status_txt)
        self.assertNotIn("pending_actions: 3", status_txt)

        fila_txt, _ = await self.router.handle_message("1001", "/fila")
        self.assertIn("Lote L1", fila_txt)
        self.assertIn("[A1]", fila_txt)
        self.assertIn("[A3]", fila_txt)

        erros_txt, _ = await self.router.handle_message("1001", "/erros")
        self.assertIn("vagas.dispatch.requested", erros_txt)
        self.assertIn("SMTP 500", erros_txt)

        reproc_txt, _ = await self.router.handle_message("1001", "/reprocessar todos")
        self.assertIn("1 item(ns) reprocessado(s)", reproc_txt)
        self.assertEqual(await self.bus.list_dlq(), [])

    async def test_atualizar_and_natural_phrase_drain_buffer(self) -> None:
        refresh_cb = AsyncMock()
        router = CommandRouter(
            self.bus,
            self.settings,
            self.agent,
            refresh_callbacks=[refresh_cb],
        )
        await self.bus.add_pending_action(
            PendingAction(
                short_id="",
                source="github",
                channel="gh",
                target="org/repo#1",
                company="Empresa X",
                title="Dev Python",
            )
        )
        await self.bus.enqueue_notification(
            NotificationItem(
                id="n10",
                category="vaga",
                title="Dev Python @ Empresa X",
                body="Remoto",
                action_short_id="A1",
            )
        )

        txt1, _ = await router.handle_message("1001", "/atualizar")
        refresh_cb.assert_awaited_once()
        self.assertIn("Lote L1", txt1)
        self.assertIn("<b>A1</b>", txt1)
        self.assertEqual(await self.bus.list_buffered_notifications(), [])

        await self.bus.enqueue_notification(
            NotificationItem(
                id="n11",
                category="email",
                title="E-mail recrutador",
                body="Disponibilidade?",
            )
        )
        txt2, _ = await router.handle_message("1001", "me dá atualizações")
        self.assertIn("E-mail recrutador", txt2)
        self.assertEqual(await self.bus.list_buffered_notifications(), [])

    async def test_ver_a1_returns_details_and_inline_buttons(self) -> None:
        await self._seed_three_actions_and_batch_l1()
        txt, markup = await self.router.handle_message("1001", "VER A1")
        self.assertIn("Ação A1", txt)
        self.assertIn("Empresa 1", txt)
        self.assertIn("Rascunho 1", txt)
        self.assertIsNotNone(markup)
        assert markup is not None
        buttons = markup["inline_keyboard"][0]
        self.assertEqual(buttons[0]["callback_data"], "approve:A1")
        self.assertEqual(buttons[1]["callback_data"], "skip:A1")

    async def test_pular_targets(self) -> None:
        await self._seed_three_actions_and_batch_l1()
        txt_pair, _ = await self.router.handle_message("1001", "PULAR A1 A2")
        self.assertIn("A1, A2", txt_pair)
        self.assertEqual((await self.bus.get_action("A1")).status, "SKIPPED")  # type: ignore[union-attr]
        self.assertEqual((await self.bus.get_action("A2")).status, "SKIPPED")  # type: ignore[union-attr]
        self.assertEqual((await self.bus.get_action("A3")).status, "PENDING_APPROVAL")  # type: ignore[union-attr]

        # Novo setup para testar PULAR L1
        bus2 = InMemoryEventBus()
        await bus2.connect()
        router2 = CommandRouter(bus2, self.settings, self.agent)
        for idx in (1, 2, 3):
            await bus2.add_pending_action(
                PendingAction(
                    short_id="",
                    source="github",
                    channel="gh",
                    target=f"org/repo#{idx}",
                    company=f"Empresa {idx}",
                    title=f"Vaga {idx}",
                )
            )
        await bus2.create_batch(["A1", "A2"])
        await router2.handle_message("1001", "PULAR L1")
        self.assertEqual((await bus2.get_action("A1")).status, "SKIPPED")  # type: ignore[union-attr]
        self.assertEqual((await bus2.get_action("A2")).status, "SKIPPED")  # type: ignore[union-attr]
        self.assertEqual((await bus2.get_action("A3")).status, "PENDING_APPROVAL")  # type: ignore[union-attr]

        # PULAR TODAS limpa o restante (A3)
        await router2.handle_message("1001", "PULAR TODAS")
        self.assertEqual((await bus2.get_action("A3")).status, "SKIPPED")  # type: ignore[union-attr]

    async def test_sim_without_dispatch_callback(self) -> None:
        # SIM A1
        await self._seed_three_actions_and_batch_l1()
        txt1, _ = await self.router.handle_message("1001", "SIM A1")
        self.assertIn("A1: aprovada", txt1)
        self.assertEqual((await self.bus.get_action("A1")).status, "APPROVED")  # type: ignore[union-attr]

        # SIM A2 A3
        txt2, _ = await self.router.handle_message("1001", "SIM A2 A3")
        self.assertIn("A2: aprovada", txt2)
        self.assertIn("A3: aprovada", txt2)

        dispatched = await self.bus.fetch_events(
            "vagas.dispatch.requested", durable="test-consumer", batch=10, timeout=0.1
        )
        self.assertEqual(
            [m.envelope.payload["action_short_id"] for m in dispatched],
            ["A1", "A2", "A3"],
        )

        # Novo barramento para testar SIM L1 e SIM TODAS
        bus2 = InMemoryEventBus()
        await bus2.connect()
        router2 = CommandRouter(bus2, self.settings, self.agent)
        for idx in (1, 2, 3):
            await bus2.add_pending_action(
                PendingAction(
                    short_id="",
                    source="github",
                    channel="gh",
                    target=f"org/repo#{idx}",
                    company=f"Empresa {idx}",
                    title=f"Vaga {idx}",
                )
            )
        await bus2.create_batch(["A1", "A2"])
        await router2.handle_message("1001", "SIM L1")
        self.assertEqual((await bus2.get_action("A1")).status, "APPROVED")  # type: ignore[union-attr]
        self.assertEqual((await bus2.get_action("A2")).status, "APPROVED")  # type: ignore[union-attr]
        self.assertEqual((await bus2.get_action("A3")).status, "PENDING_APPROVAL")  # type: ignore[union-attr]

        await router2.handle_message("1001", "SIM TODAS")
        self.assertEqual((await bus2.get_action("A3")).status, "APPROVED")  # type: ignore[union-attr]

    async def test_sim_with_mocked_dispatch_callback(self) -> None:
        await self._seed_three_actions_and_batch_l1()
        dispatched_ids: list[str] = []

        async def mock_dispatch(action: PendingAction) -> str:
            dispatched_ids.append(action.short_id)
            await self.bus.update_action_status(action.short_id, "DISPATCHED")
            return "enviada"

        router = CommandRouter(
            self.bus,
            self.settings,
            self.agent,
            dispatch_callback=mock_dispatch,
        )
        txt, _ = await router.handle_message("1001", "SIM L1")
        self.assertEqual(dispatched_ids, ["A1", "A2"])
        self.assertIn("A1: despachada (enviada)", txt)
        self.assertIn("A2: despachada (enviada)", txt)
        self.assertEqual((await self.bus.get_action("A1")).status, "DISPATCHED")  # type: ignore[union-attr]

    async def test_handle_callback_view_approve_skip(self) -> None:
        await self._seed_three_actions_and_batch_l1()

        toast_v, msg_v = await self.router.handle_callback("1001", "view:A1")
        self.assertIn("Detalhes A1", toast_v)
        self.assertIn("Empresa 1", msg_v)

        toast_a, msg_a = await self.router.handle_callback("1001", "approve:A1")
        self.assertIn("A1 processada", toast_a)
        self.assertIn("A1: aprovada", msg_a)
        self.assertEqual((await self.bus.get_action("A1")).status, "APPROVED")  # type: ignore[union-attr]

        toast_s, msg_s = await self.router.handle_callback("1001", "skip:A2")
        self.assertIn("A2 pulada", toast_s)
        self.assertIn("SKIPPED", msg_s)
        self.assertEqual((await self.bus.get_action("A2")).status, "SKIPPED")  # type: ignore[union-attr]

    async def test_free_chat_forwards_to_agent_and_persists_conversation_id(self) -> None:
        agent = FakeAgent(
            replies=[
                AgentReply(text="Oi Leonardo!", conversation_id="conv-xyz-1"),
                AgentReply(text="Continuando a conversa.", conversation_id="conv-xyz-1"),
            ]
        )
        router = CommandRouter(self.bus, self.settings, agent)

        r1, _ = await router.handle_message("1001", "Quais vagas de Python temos hoje?")
        self.assertEqual(r1, "Oi Leonardo!")
        self.assertEqual(
            await self.bus.kv_get(BUCKET_STATE, "bridge_conversation_id"),
            "conv-xyz-1",
        )

        r2, _ = await router.handle_message("1001", "E sobre a primeira delas?")
        self.assertEqual(r2, "Continuando a conversa.")
        self.assertEqual(
            agent.calls,
            [
                ("Quais vagas de Python temos hoje?", None),
                ("E sobre a primeira delas?", "conv-xyz-1"),
            ],
        )


class TestFormatting(unittest.TestCase):
    def test_markdown_to_telegram_html_elements_and_escapes(self) -> None:
        src = (
            "**negrito** e __italico__ e *italico* com seen_email e vagas_db\n"
            "~~tachado~~ e ||spoiler|| e `cmd`\n"
            "```python\n"
            "print(1)\n"
            "```\n"
            "[Site](https://example.com)\n"
            "> citação\n"
            "<script>alert(1)</script>"
        )
        rendered = markdown_to_telegram_html(src)

        self.assertIn("<b>negrito</b>", rendered)
        self.assertIn("<i>italico</i>", rendered)
        self.assertEqual(rendered.count("<i>italico</i>"), 2)
        self.assertIn("seen_email", rendered)
        self.assertIn("vagas_db", rendered)
        self.assertNotIn("<i>email</i>", rendered)
        self.assertIn("<s>tachado</s>", rendered)
        self.assertIn("<tg-spoiler>spoiler</tg-spoiler>", rendered)
        self.assertIn("<code>cmd</code>", rendered)
        self.assertIn('<pre><code class="language-python">print(1)</code></pre>', rendered)
        self.assertIn('<a href="https://example.com">Site</a>', rendered)
        self.assertIn("<blockquote>citação</blockquote>", rendered)
        self.assertIn("&lt;script&gt;alert(1)&lt;/script&gt;", rendered)
        self.assertNotIn("<script>", rendered)

    def test_markdown_to_telegram_html_preserves_snake_case_and_multiline_quote(self) -> None:
        src = "Campos: seen_email_id, vagas_db_path e __destaque__\n> linha 1\n> linha 2"
        rendered = markdown_to_telegram_html(src)
        self.assertIn("seen_email_id", rendered)
        self.assertIn("vagas_db_path", rendered)
        self.assertIn("<i>destaque</i>", rendered)
        self.assertIn("<blockquote>linha 1\nlinha 2</blockquote>", rendered)


class TestTelegramClientFallback(unittest.IsolatedAsyncioTestCase):
    async def test_send_message_falls_back_to_plain_text_on_entity_parse_error(self) -> None:
        client = TelegramClient(token="fake-token")
        mock_request = AsyncMock(
            side_effect=[
                TelegramError("Bad Request: can't parse entities"),
                {"message_id": 77, "text": "Mensagem"},
            ]
        )
        with patch.object(client, "_request", mock_request):
            result = await client.send_message("1001", "<b>Quebrado", parse_mode="HTML")

        self.assertEqual(result, [{"message_id": 77, "text": "Mensagem"}])
        self.assertEqual(mock_request.await_count, 2)

        first_call = mock_request.await_args_list[0]
        second_call = mock_request.await_args_list[1]
        self.assertEqual(first_call.args[0], "sendMessage")
        self.assertEqual(first_call.args[1]["parse_mode"], "HTML")
        self.assertEqual(second_call.args[0], "sendMessage")
        self.assertNotIn("parse_mode", second_call.args[1])
        self.assertEqual(second_call.args[1]["text"], "<b>Quebrado")

    async def test_send_message_propagates_non_entity_telegram_error(self) -> None:
        client = TelegramClient(token="fake-token")
        mock_request = AsyncMock(side_effect=TelegramError("Unauthorized"))
        with (
            patch.object(client, "_request", mock_request),
            self.assertRaises(TelegramError),
        ):
            await client.send_message("1001", "<b>Oi</b>", parse_mode="HTML")


class TestRouterHtmlFormatting(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.bus = InMemoryEventBus()
        await self.bus.connect()
        await self.bus.ensure_topology()
        self.settings = Settings(
            telegram_bot_token="fake-token",
            telegram_chat_id="1001",
            telegram_notify_chat_id="-100999",
            notify_window_start="13:00",
            notify_window_end="22:00",
            notify_tz="America/Sao_Paulo",
        )
        self.agent = FakeAgent()
        self.router = CommandRouter(self.bus, self.settings, self.agent)

    async def test_funil_formats_icons_code_and_bold_company(self) -> None:
        proc = MagicMock()
        proc.returncode = 0
        proc.communicate = AsyncMock(
            return_value=(
                (
                    "#136 [PROPOSTA] GNX / EMBRASERV — Auxiliar Operacional "
                    "(PRESENCIAL | Prudente)\n"
                ).encode(),
                b"",
            )
        )
        with patch(
            "job_autopilot.bridge.router.asyncio.create_subprocess_exec",
            AsyncMock(return_value=proc),
        ):
            txt, markup = await self.router.handle_message("1001", "/funil")

        self.assertIsNone(markup)
        self.assertIn("🟢", txt)
        self.assertIn("<code>#136</code>", txt)
        self.assertIn("<b>GNX / EMBRASERV</b>", txt)

    async def test_ver_a1_renders_expandable_blockquotes_and_link(self) -> None:
        await self.bus.add_pending_action(
            PendingAction(
                short_id="",
                source="github",
                channel="gh",
                target="backend-br/vagas#1",
                company="Empresa Teste",
                title="Dev Backend",
                url="https://github.com/backend-br/vagas/issues/1",
                draft_body="Olá recrutador,\nsegue meu currículo.",
                github_comment_body="Candidatura enviada por e-mail!",
            )
        )

        txt, markup = await self.router.handle_message("1001", "VER A1")
        self.assertIsNotNone(markup)
        self.assertIn("<blockquote expandable>", txt)
        self.assertIn('<a href="https://github.com/backend-br/vagas/issues/1">', txt)
        self.assertIn("Olá recrutador,", txt)
        self.assertIn("Candidatura enviada por e-mail!", txt)

    async def test_free_chat_converts_markdown_to_telegram_html(self) -> None:
        agent = FakeAgent(
            replies=[
                AgentReply(
                    text="**Resumo** e `seen_email`",
                    conversation_id="conv-md-1",
                )
            ]
        )
        router = CommandRouter(self.bus, self.settings, agent)

        txt, markup = await router.handle_message("1001", "Me dá um resumo")
        self.assertIsNone(markup)
        self.assertEqual(txt, "<b>Resumo</b> e <code>seen_email</code>")

    async def test_fila_orders_numerically_and_formats_blockquote(self) -> None:
        from job_autopilot.bridge.formatting import clean_job_title, natural_id_key

        self.assertEqual(
            clean_job_title("[Remoto] [hsnlabs] Dev Python na hsnlabs", "hsnlabs"),
            "Dev Python",
        )
        self.assertEqual(
            sorted(["A10", "A2", "A1", "A11"], key=natural_id_key),
            ["A1", "A2", "A10", "A11"],
        )

        for idx in range(1, 11):
            await self.bus.add_pending_action(
                PendingAction(
                    short_id="",
                    source="github_br",
                    channel="github_comment",
                    target=f"https://github.com/backend-br/vagas/issues/{idx}",
                    company=f"Emp{idx}",
                    title=f"[Remoto] Dev Jr - Emp{idx}",
                    score=80.0,
                    url=f"https://github.com/backend-br/vagas/issues/{idx}",
                )
            )
        await self.bus.create_batch([f"A{i}" for i in range(1, 11)])

        fila_txt, _ = await self.router.handle_message("1001", "/fila")
        self.assertIn("Lote L1", fila_txt)
        self.assertIn("<blockquote expandable>", fila_txt)
        self.assertIn("🟡 Aguardando", fila_txt)
        self.assertLess(fila_txt.index("[A2]"), fila_txt.index("[A10]"))

    def test_digest_merges_channel_and_link_without_duplicate_urls(self) -> None:
        from job_autopilot.bridge.digest import format_digest
        from job_autopilot.messaging import NotificationItem

        item = NotificationItem(
            id="j1",
            category="vaga",
            title="hsnlabs — [Remoto] Estágio em IA na hsnlabs (91%)",
            body=(
                "Canal: github_comment -> https://github.com/backend-br/vagas/issues/12508\n"
                "Matches: Python, FastAPI\n"
                "Gaps: LangChain\n"
                "Link: https://github.com/backend-br/vagas/issues/12508"
            ),
            action_short_id="A11",
        )
        rendered = format_digest([item], batch_id="L1", html_mode=True)
        self.assertEqual(rendered.count("https://github.com/backend-br/vagas/issues/12508"), 1)
        self.assertIn("🔥 <b>91%</b>", rendered)
        self.assertIn("<i>Estágio em IA</i>", rendered)
        self.assertNotIn("━━", rendered)


if __name__ == "__main__":
    unittest.main()
