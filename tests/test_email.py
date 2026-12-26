"""Testes unitários e assíncronos da Fase 2 (triagem Gmail, IMAP IDLE, sync e /email)."""

from __future__ import annotations

import socket
import sqlite3
import tempfile
import threading
import unittest
from email.message import EmailMessage
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

from job_autopilot.agent.provider import AgentProvider, AgentReply
from job_autopilot.bridge import CommandRouter
from job_autopilot.config import Settings
from job_autopilot.email.imap_idle import ImapIdleClient
from job_autopilot.email.parser import (
    EmailMessageSummary,
    classify_email,
    decode_mime_header,
    extract_email_body,
    is_recruitment_candidate,
    match_vaga,
)
from job_autopilot.email.sync_bridge import load_active_vagas, sync_vaga_status
from job_autopilot.email.worker import GmailWatcher
from job_autopilot.messaging import InMemoryEventBus


class FakeAgent(AgentProvider):
    async def ask(
        self, prompt: str, conversation_id: str | None = None
    ) -> AgentReply:
        return AgentReply(text="Ok", conversation_id=conversation_id)


class SocketPairFakeMail:
    """Simula objeto IMAP4_SSL mínimo sobre um socketpair para testar wait_idle."""

    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock
        self._tag_counter = 0
        self.tagged_commands: dict[str, Any] = {}
        self.sent_frames: list[bytes] = []

    def socket(self) -> socket.socket:
        return self._sock

    def _new_tag(self) -> str:
        self._tag_counter += 1
        tag = f"TAG{self._tag_counter}"
        self.tagged_commands[tag] = None
        return tag

    def send(self, data: bytes) -> None:
        self.sent_frames.append(data)
        self._sock.sendall(data)

    def readline(self) -> bytes:
        buf = bytearray()
        while True:
            chunk = self._sock.recv(1)
            if not chunk:
                break
            buf.extend(chunk)
            if chunk == b"\n":
                break
        return bytes(buf)


class RecordingFakeMail:
    """Simula respostas SELECT/UID SEARCH/UID FETCH registrando chamadas."""

    def __init__(
        self,
        search_uids: bytes = b"101",
        fetch_items: list[Any] | None = None,
    ) -> None:
        self.select_calls: list[tuple[str, bool]] = []
        self.uid_calls: list[tuple[Any, ...]] = []
        self._search_uids = search_uids
        self._fetch_items = fetch_items or []

    def select(self, mailbox: str, readonly: bool = False) -> tuple[str, list[bytes]]:
        self.select_calls.append((mailbox, readonly))
        return ("OK", [b"1"])

    def uid(self, command: str, *args: Any) -> tuple[str, list[Any]]:
        self.uid_calls.append((command, *args))
        if command.upper() == "SEARCH":
            return ("OK", [self._search_uids])
        if command.upper() == "FETCH":
            return ("OK", self._fetch_items)
        return ("BAD", [])


class TestEmailParser(unittest.TestCase):
    def test_decode_mime_header_utf8_and_iso8859_1(self) -> None:
        utf8_hdr = "=?UTF-8?B?Q2FuZGlkYXR1cmEgZW0gU8OjbyBQYXVsbw==?="
        iso_hdr = "=?ISO-8859-1?Q?Convite_para_Sele=E7=E3o?="
        mixed_hdr = "RH =?UTF-8?B?U29sdcOnw7Vlcw==?= <rh@empresa.com>"

        self.assertEqual(decode_mime_header(utf8_hdr), "Candidatura em São Paulo")
        self.assertEqual(decode_mime_header(iso_hdr), "Convite para Seleção")
        self.assertEqual(decode_mime_header(mixed_hdr), "RH Soluções <rh@empresa.com>")
        self.assertEqual(decode_mime_header(None), "")

    def test_extract_email_body_strips_script_and_style_from_html(self) -> None:
        msg = EmailMessage()
        msg.set_content(
            """
            <html>
              <head>
                <title>Ignorar título</title>
                <style>.hidden { display: none; } body { color: #000; }</style>
              </head>
              <body>
                <script type="text/javascript">var secret = "nao_deve_aparecer";</script>
                <!-- comentario oculto -->
                <p>Ol&aacute; Leonardo,</p>
                <p>Avan&ccedil;amos com sua candidatura!<br>Atenciosamente.</p>
              </body>
            </html>
            """,
            subtype="html",
            charset="utf-8",
        )

        body = extract_email_body(msg)
        self.assertIn("Olá Leonardo,", body)
        self.assertIn("Avançamos com sua candidatura!", body)
        self.assertIn("Atenciosamente.", body)
        self.assertNotIn("nao_deve_aparecer", body)
        self.assertNotIn("display: none", body)
        self.assertNotIn("Ignorar título", body)
        self.assertNotIn("comentario oculto", body)

    def test_is_recruitment_candidate(self) -> None:
        self.assertTrue(
            is_recruitment_candidate("no-reply@gupy.io", "Atualização da candidatura")
        )
        self.assertTrue(
            is_recruitment_candidate("pessoa@empresa.com", "Convite para entrevista técnica")
        )
        self.assertTrue(
            is_recruitment_candidate(
                "contato@acme.com.br",
                "Retorno sobre sua inscrição",
                tracked_companies=("Acme Tecnologia",),
            )
        )
        self.assertFalse(
            is_recruitment_candidate("fatura@banco.com", "Sua fatura mensal fechou")
        )

    def test_match_vaga_accented_company_and_ignores_short_names(self) -> None:
        active_vagas = [
            {"id": 1, "empresa": "XP", "titulo": "Dev Python", "status": "INSCRITO"},
            {"id": 2, "empresa": "OI", "titulo": "Backend", "status": "INSCRITO"},
            {
                "id": 3,
                "empresa": "Soluções Ágeis Ltda",
                "titulo": "Desenvolvedor Python",
                "status": "EM_ANALISE",
            },
        ]

        # Nome curto (< 3 chars) nunca casa, mesmo com 'xp' ou 'oi' no texto
        no_match = match_vaga(
            "contato@outro.com",
            "Oi, confira sua experiência XP",
            "Olá, tudo bem?",
            active_vagas,
        )
        self.assertIsNone(no_match)

        # Empresa com acento + sufixo corporativo casa sem acento no e-mail
        matched = match_vaga(
            "rh@solucoesageis.com.br",
            "Processo seletivo Solucoes Ageis",
            "Sobre a vaga de Desenvolvedor Python.",
            active_vagas,
        )
        self.assertIsNotNone(matched)
        assert matched is not None
        self.assertEqual(matched["id"], 3)

    def test_classify_email_all_categories(self) -> None:
        active_vagas = [
            {
                "id": 10,
                "empresa": "Beta Tech",
                "titulo": "Backend Python",
                "status": "INSCRITO",
            }
        ]

        def make_msg(sender: str, subject: str, body: str) -> EmailMessageSummary:
            return EmailMessageSummary(
                message_id=f"<{subject[:8]}@test>",
                uid="1",
                folder="INBOX",
                sender=sender,
                subject=subject,
                date_iso="2026-12-22T12:00:00+00:00",
                body_text=body,
            )

        # REJEITADO
        res_rej = classify_email(
            make_msg(
                "rh@betatech.com",
                "Retorno Beta Tech",
                "Infelizmente não seguiremos com sua candidatura para Backend Python.",
            ),
            active_vagas,
        )
        self.assertEqual(res_rej.kind, "STATUS_UPDATE")
        self.assertEqual(res_rej.suggested_status, "REJEITADO")
        self.assertEqual(res_rej.matched_vaga_id, 10)

        # ENCERRADA
        res_closed = classify_email(
            make_msg(
                "rh@betatech.com",
                "Atualização Beta Tech",
                "Informamos que esta vaga encerrada foi cancelada pela área.",
            ),
            active_vagas,
        )
        self.assertEqual(res_closed.kind, "STATUS_UPDATE")
        self.assertEqual(res_closed.suggested_status, "ENCERRADA")
        self.assertEqual(res_closed.matched_vaga_id, 10)

        # PROPOSTA
        res_offer = classify_email(
            make_msg(
                "rh@betatech.com",
                "Carta oferta Beta Tech",
                "Temos o prazer de enviar sua proposta salarial para Backend Python.",
            ),
            active_vagas,
        )
        self.assertEqual(res_offer.kind, "STATUS_UPDATE")
        self.assertEqual(res_offer.suggested_status, "PROPOSTA")
        self.assertEqual(res_offer.matched_vaga_id, 10)

        # ACTION_REQUIRED - Mindsight
        res_mindsight = classify_email(
            make_msg(
                "noreply@mindsight.com.br",
                "Beta Tech - Etapa de perfil",
                "Acesse a plataforma Mindsight para responder seu questionário.",
            ),
            active_vagas,
        )
        self.assertEqual(res_mindsight.kind, "ACTION_REQUIRED")
        self.assertEqual(res_mindsight.priority, "high")
        self.assertEqual(res_mindsight.suggested_status, "EM_ANALISE")

        # ACTION_REQUIRED - Gupy
        res_gupy = classify_email(
            make_msg(
                "nao-responda@gupy.io",
                "Beta Tech na Gupy: nova etapa liberada",
                "Você tem até sexta para concluir o teste de fit cultural na Gupy.",
            ),
            active_vagas,
        )
        self.assertEqual(res_gupy.kind, "ACTION_REQUIRED")
        self.assertEqual(res_gupy.priority, "high")
        self.assertEqual(res_gupy.suggested_status, "EM_ANALISE")

        # ACTION_REQUIRED - Entrevista
        res_interview = classify_email(
            make_msg(
                "talent@betatech.com",
                "Convite para entrevista - Beta Tech",
                "Gostaríamos de agendar sua entrevista técnica para esta semana.",
            ),
            active_vagas,
        )
        self.assertEqual(res_interview.kind, "ACTION_REQUIRED")
        self.assertEqual(res_interview.priority, "high")
        self.assertEqual(res_interview.suggested_status, "ENTREVISTA")

        # JOB_ALERT (nunca sugere status nem associa vaga do funil)
        res_alert = classify_email(
            make_msg(
                "jobalerts-noreply@linkedin.com",
                "Alerta de vagas: 15 novas vagas para você",
                "Confira novas vagas recomendadas de Python na Beta Tech e outras.",
            ),
            active_vagas,
        )
        self.assertEqual(res_alert.kind, "JOB_ALERT")
        self.assertIsNone(res_alert.suggested_status)
        self.assertIsNone(res_alert.matched_vaga_id)
        self.assertEqual(res_alert.matched_empresa, "")

        # REJEITADO mesmo quando rodapé menciona plataforma Mindsight
        res_rej_mindsight = classify_email(
            make_msg(
                "noreply@mindsight.com.br",
                "Retorno Beta Tech",
                "Infelizmente não seguiremos com sua candidatura. Equipe Mindsight.",
            ),
            active_vagas,
        )
        self.assertEqual(res_rej_mindsight.kind, "STATUS_UPDATE")
        self.assertEqual(res_rej_mindsight.suggested_status, "REJEITADO")

        # IGNORE
        res_ignore = classify_email(
            make_msg(
                "newsletter@loja.com",
                "Ofertas da semana",
                "Aproveite descontos em eletrônicos até domingo.",
            ),
            active_vagas,
        )
        self.assertEqual(res_ignore.kind, "IGNORE")
        self.assertIsNone(res_ignore.suggested_status)

    def test_human_reply_from_active_company_is_not_ignored(self) -> None:
        active_vagas = [
            {
                "id": 10,
                "empresa": "Beta Tech",
                "titulo": "Backend Python",
                "status": "INSCRITO",
            }
        ]
        msg = EmailMessageSummary(
            message_id="<human-1@betatech.com>",
            uid="2",
            folder="INBOX",
            sender="ana@betatech.com",
            subject="Re: Beta Tech",
            date_iso="2026-12-22T14:00:00+00:00",
            body_text="Olá, gostaríamos de alinhar sobre a vaga",
        )
        res = classify_email(msg, active_vagas)
        self.assertNotEqual(res.kind, "IGNORE")
        self.assertIn(res.kind, ("STATUS_UPDATE", "ACTION_REQUIRED"))
        self.assertEqual(res.matched_vaga_id, 10)
        if res.kind == "STATUS_UPDATE":
            self.assertEqual(res.suggested_status, "EM_ANALISE")


class TestSyncBridge(unittest.IsolatedAsyncioTestCase):
    def test_load_active_vagas_from_temp_sqlite(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            org_dir = Path(tmpdir)
            self.assertEqual(load_active_vagas(org_dir), [])

            db_path = org_dir / "vagas.db"
            conn = sqlite3.connect(db_path)
            try:
                conn.execute(
                    """
                    CREATE TABLE vagas (
                        id INTEGER PRIMARY KEY,
                        empresa TEXT,
                        titulo TEXT,
                        status TEXT
                    )
                    """
                )
                rows = [
                    (1, "Emp 1", "Dev 1", "INSCRITO"),
                    (2, "Emp 2", "Dev 2", "REJEITADO"),
                    (3, "Emp 3", "Dev 3", "EM_ANALISE"),
                    (4, "Emp 4", "Dev 4", "ENCERRADA"),
                    (5, "Emp 5", "Dev 5", "ENTREVISTA"),
                    (6, "Emp 6", "Dev 6", "PROPOSTA"),
                    (7, "Emp 7", "Dev 7", "OPORTUNIDADE"),
                ]
                conn.executemany(
                    "INSERT INTO vagas (id, empresa, titulo, status) VALUES (?, ?, ?, ?)",
                    rows,
                )
                conn.commit()
            finally:
                conn.close()

            active = load_active_vagas(org_dir)
            self.assertEqual([v["id"] for v in active], [7, 6, 5, 3, 1])

    async def test_sync_vaga_status_dry_run_does_not_spawn_subprocess(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            ok, msg = await sync_vaga_status(
                Path(tmpdir),
                vaga_id=42,
                new_status="entrevista",
                nota="Email recebido",
                dry_run=True,
            )
            self.assertTrue(ok)
            self.assertEqual(msg, "[dry-run] #42 -> ENTREVISTA")


class TestImapIdleClient(unittest.TestCase):
    def _run_wait_idle_scenario(
        self, send_exists: bool, timeout_seconds: int
    ) -> tuple[bool, list[bytes], list[bytes]]:
        client_sock, server_sock = socket.socketpair()
        server_received: list[bytes] = []
        server_error: list[BaseException] = []

        def server_thread() -> None:
            try:
                server_sock.settimeout(5.0)
                idle_line = b""
                while not idle_line.endswith(b"\n"):
                    chunk = server_sock.recv(1)
                    if not chunk:
                        break
                    idle_line += chunk
                server_received.append(idle_line)
                tag = idle_line.split(b" ", 1)[0]

                server_sock.sendall(b"+ idling\r\n")
                if send_exists:
                    server_sock.sendall(b"* 42 EXISTS\r\n")

                done_line = b""
                while not done_line.endswith(b"\n"):
                    chunk = server_sock.recv(1)
                    if not chunk:
                        break
                    done_line += chunk
                server_received.append(done_line)
                server_sock.sendall(tag + b" OK IDLE terminated\r\n")
            except BaseException as exc:  # noqa: BLE001  # pragma: no cover - debug fallback
                server_error.append(exc)

        thread = threading.Thread(target=server_thread, daemon=True)
        thread.start()

        try:
            fake_mail = SocketPairFakeMail(client_sock)
            client = ImapIdleClient("imap.gmail.com", 993, "u@gmail.com", "pass")
            result = client.wait_idle(fake_mail, timeout_seconds=timeout_seconds)  # type: ignore[arg-type]
        finally:
            thread.join(timeout=5.0)
            client_sock.close()
            server_sock.close()

        self.assertEqual(server_error, [])
        return result, server_received, fake_mail.sent_frames

    def test_wait_idle_returns_true_on_exists(self) -> None:
        got_exists, server_received, sent_frames = self._run_wait_idle_scenario(
            send_exists=True,
            timeout_seconds=5,
        )
        self.assertTrue(got_exists)
        self.assertIn(b"IDLE\r\n", server_received[0])
        self.assertEqual(server_received[1], b"DONE\r\n")
        self.assertIn(b"DONE\r\n", sent_frames)

    def test_wait_idle_returns_false_on_timeout_and_renews_with_done(self) -> None:
        got_exists, server_received, sent_frames = self._run_wait_idle_scenario(
            send_exists=False,
            timeout_seconds=1,
        )
        self.assertFalse(got_exists)
        self.assertIn(b"IDLE\r\n", server_received[0])
        self.assertEqual(server_received[1], b"DONE\r\n")
        self.assertIn(b"DONE\r\n", sent_frames)

    def test_fetch_headers_since_uses_readonly_and_body_peek(self) -> None:
        raw_headers = (
            b"From: =?UTF-8?B?UkggR3VweQ==?= <nao-responda@gupy.io>\r\n"
            b"Subject: =?UTF-8?B?QXR1YWxpemHDp8Ojbw==?=\r\n"
            b"Date: Tue, 22 Dec 2026 10:15:00 -0300\r\n"
            b"Message-ID: <abc-101@gupy.io>\r\n\r\n"
        )
        fake_mail = RecordingFakeMail(
            search_uids=b"101",
            fetch_items=[(b"1 (UID 101 BODY[HEADER.FIELDS (...)] {120}", raw_headers), b")"],
        )
        client = ImapIdleClient("imap.gmail.com", 993, "u@gmail.com", "pass")

        headers = client.fetch_headers_since(
            fake_mail,  # type: ignore[arg-type]
            mailbox="[Gmail]/All Mail",
            since_date="19-Dec-2026",
        )

        self.assertEqual(fake_mail.select_calls, [('"[Gmail]/All Mail"', True)])
        fetch_calls = [c for c in fake_mail.uid_calls if c[0] == "FETCH"]
        self.assertEqual(len(fetch_calls), 1)
        self.assertIn("BODY.PEEK[HEADER.FIELDS", fetch_calls[0][2])

        self.assertEqual(len(headers), 1)
        self.assertEqual(headers[0]["uid"], "101")
        self.assertEqual(headers[0]["message_id"], "<abc-101@gupy.io>")
        self.assertEqual(headers[0]["sender"], "RH Gupy <nao-responda@gupy.io>")
        self.assertEqual(headers[0]["subject"], "Atualização")


class TestGmailWatcher(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.bus = InMemoryEventBus()
        await self.bus.connect()
        await self.bus.ensure_topology()
        self.settings = Settings(
            organizador_dir=Path("/tmp/nonexistent-org-dir"),
            gmail_user="user@gmail.com",
            gmail_app_password="app-password",
            gmail_sync_enabled=True,
        )
        self.active_vagas = [
            {
                "id": 77,
                "empresa": "Alpha Tech",
                "titulo": "Backend Python",
                "status": "INSCRITO",
            }
        ]

    def _msg(self, msg_id: str, sender: str, subject: str, body: str) -> EmailMessageSummary:
        return EmailMessageSummary(
            message_id=msg_id,
            uid="10",
            folder="INBOX",
            sender=sender,
            subject=subject,
            date_iso="2026-12-22T12:30:00+00:00",
            body_text=body,
        )

    async def test_deduplication_skips_already_processed_message(self) -> None:
        watcher = GmailWatcher(self.bus, self.settings, dry_run=True)
        msg = self._msg(
            "<dup-1@alphatech.com>",
            "rh@alphatech.com",
            "Convite para entrevista Alpha Tech",
            "Vamos agendar sua entrevista.",
        )

        first = await watcher.process_messages([msg], active_vagas=self.active_vagas)
        second = await watcher.process_messages([msg], active_vagas=self.active_vagas)

        self.assertEqual(first["processed"], 1)
        self.assertEqual(first["skipped_seen"], 0)
        self.assertEqual(second["processed"], 0)
        self.assertEqual(second["skipped_seen"], 1)
        self.assertEqual(len(await self.bus.list_buffered_notifications()), 1)

    async def test_status_update_calls_sync_vaga_status_and_respects_dry_run(self) -> None:
        msg_live = self._msg(
            "<rej-1@alphatech.com>",
            "rh@alphatech.com",
            "Retorno Alpha Tech",
            "Infelizmente não seguiremos com sua candidatura.",
        )

        with patch(
            "job_autopilot.email.worker.sync_vaga_status",
            new=AsyncMock(return_value=(True, "OK: #77 -> REJEITADO")),
        ) as mock_sync:
            watcher_live = GmailWatcher(self.bus, self.settings, dry_run=False)
            res_live = await watcher_live.process_messages(
                [msg_live], active_vagas=self.active_vagas
            )

            self.assertEqual(res_live["status_updated"], 1)
            self.assertEqual(res_live["synced"], 1)
            mock_sync.assert_awaited_once()
            args, kwargs = mock_sync.await_args
            self.assertEqual(args[0], self.settings.organizador_dir)
            self.assertEqual(args[1], 77)
            self.assertEqual(args[2], "REJEITADO")
            self.assertFalse(kwargs.get("dry_run", False))

        events = await self.bus.fetch_events(
            "vagas.email.status_updated", durable="test-status", batch=10, timeout=0.1
        )
        self.assertEqual(len(events), 1)
        self.assertTrue(events[0].envelope.payload["synced"])

        msg_dry = self._msg(
            "<rej-2@alphatech.com>",
            "rh@alphatech.com",
            "Retorno Alpha Tech 2",
            "Infelizmente não seguiremos com sua candidatura.",
        )
        with patch(
            "job_autopilot.email.worker.sync_vaga_status",
            new=AsyncMock(return_value=(True, "[dry-run]")),
        ) as mock_sync_dry:
            watcher_dry = GmailWatcher(self.bus, self.settings, dry_run=True)
            res_dry = await watcher_dry.process_messages(
                [msg_dry], active_vagas=self.active_vagas
            )

            self.assertEqual(res_dry["status_updated"], 1)
            self.assertEqual(res_dry["synced"], 0)
            mock_sync_dry.assert_not_awaited()

    async def test_action_required_enqueues_high_priority_lembrete(self) -> None:
        watcher = GmailWatcher(self.bus, self.settings, dry_run=False)
        msg = self._msg(
            "<act-1@gupy.io>",
            "nao-responda@gupy.io",
            "Alpha Tech: convite para entrevista",
            "Acesse o link para agendar sua entrevista com o time.",
        )

        res = await watcher.process_messages([msg], active_vagas=self.active_vagas)
        self.assertEqual(res["action_required"], 1)

        notifs = await self.bus.list_buffered_notifications()
        self.assertEqual(len(notifs), 1)
        self.assertEqual(notifs[0].category, "lembrete")
        self.assertEqual(notifs[0].priority, "high")

        events = await self.bus.fetch_events(
            "vagas.email.action_required", durable="test-action", batch=10, timeout=0.1
        )
        self.assertEqual(len(events), 1)

    async def test_job_alert_never_calls_sync_vaga_status(self) -> None:
        msg = self._msg(
            "<alert-1@linkedin.com>",
            "jobalerts-noreply@linkedin.com",
            "Alerta de vagas: novas vagas para você",
            "Confira oportunidades recomendadas na Alpha Tech e outras empresas.",
        )

        with patch(
            "job_autopilot.email.worker.sync_vaga_status",
            new=AsyncMock(return_value=(True, "OK")),
        ) as mock_sync:
            watcher = GmailWatcher(self.bus, self.settings, dry_run=False)
            res = await watcher.process_messages([msg], active_vagas=self.active_vagas)

            self.assertEqual(res["job_alerts"], 1)
            self.assertEqual(res["synced"], 0)
            mock_sync.assert_not_awaited()

        events = await self.bus.fetch_events(
            "vagas.email.job_alert", durable="test-alert", batch=10, timeout=0.1
        )
        self.assertEqual(len(events), 1)

    async def test_exception_during_processing_goes_to_dlq(self) -> None:
        watcher = GmailWatcher(self.bus, self.settings, dry_run=False)
        msg = self._msg(
            "<err-1@alphatech.com>",
            "rh@alphatech.com",
            "Assunto qualquer",
            "Corpo qualquer",
        )

        with patch(
            "job_autopilot.email.worker.classify_email",
            side_effect=RuntimeError("falha simulada no parser"),
        ):
            res = await watcher.process_messages([msg], active_vagas=self.active_vagas)

        self.assertEqual(res["errors"], 1)
        self.assertEqual(res["processed"], 0)

        dlq_items = await self.bus.list_dlq()
        self.assertEqual(len(dlq_items), 1)
        self.assertEqual(dlq_items[0].subject, "vagas.email.process")
        self.assertIn("falha simulada no parser", dlq_items[0].last_error)


class TestRouterEmailCommand(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.bus = InMemoryEventBus()
        await self.bus.connect()
        await self.bus.ensure_topology()
        self.settings = Settings(
            telegram_bot_token="fake-token",
            telegram_chat_id="1001",
            telegram_notify_chat_id="-100999",
        )
        self.agent = FakeAgent()

    async def test_email_command_with_mocked_callback(self) -> None:
        email_cb = AsyncMock(
            return_value={"processed": 4, "updates": 2, "reminders": 1}
        )
        router = CommandRouter(
            self.bus,
            self.settings,
            self.agent,
            email_refresh_callback=email_cb,
        )

        reply, markup = await router.handle_message("1001", "/email")
        email_cb.assert_awaited_once()
        self.assertIsNone(markup)
        self.assertIn("processados=4", reply)
        self.assertIn("atualizações=2", reply)
        self.assertIn("lembretes=1", reply)

    async def test_email_command_reads_watcher_catchup_keys(self) -> None:
        email_cb = AsyncMock(
            return_value={
                "processed": 3,
                "status_updated": 1,
                "action_required": 2,
                "job_alerts": 0,
                "synced": 1,
            }
        )
        router = CommandRouter(
            self.bus,
            self.settings,
            self.agent,
            email_refresh_callback=email_cb,
        )

        reply, markup = await router.handle_message("1001", "/email")
        email_cb.assert_awaited_once()
        self.assertIsNone(markup)
        self.assertIn("processados=3", reply)
        self.assertIn("atualizações=1", reply)
        self.assertIn("lembretes=2", reply)

    async def test_email_command_without_callback_configured(self) -> None:
        router = CommandRouter(self.bus, self.settings, self.agent)

        reply, markup = await router.handle_message("1001", "/email")
        self.assertIsNone(markup)
        self.assertIn("não configurada", reply)
        self.assertIn("GMAIL_USER", reply)

    async def test_email_command_passes_days_argument(self) -> None:
        received_days: list[int] = []

        async def email_cb(days: int = 2) -> dict[str, int]:
            received_days.append(days)
            return {"processed": 5, "status_updated": 2, "action_required": 1}

        router = CommandRouter(
            self.bus,
            self.settings,
            self.agent,
            email_refresh_callback=email_cb,
        )

        reply, markup = await router.handle_message("1001", "/email 7")
        self.assertIsNone(markup)
        self.assertEqual(received_days, [7])
        self.assertIn("processados=5", reply)
        self.assertIn("atualizações=2", reply)
        self.assertIn("lembretes=1", reply)

    async def test_cli_dry_run_uses_in_memory_bus_without_nats(self) -> None:
        import argparse
        from unittest.mock import patch

        from job_autopilot.email import worker as worker_mod

        args = argparse.Namespace(once=True, dry_run=True, days=2, log_level="INFO")
        settings = Settings(
            gmail_user="u@gmail.com",
            gmail_app_password="app-password",
            organizador_dir=Path("/tmp/nao_existe_org"),
        )
        with (
            patch.object(worker_mod, "_build_nats_bus", side_effect=AssertionError("Não deve usar NatsJetStreamBus em --dry-run")),
            patch.object(worker_mod.GmailWatcher, "run_catchup_scan", AsyncMock(return_value={"processed": 0})),
        ):
            rc = await worker_mod._run_cli(args, settings)
        self.assertEqual(rc, 0)


if __name__ == "__main__":
    unittest.main()
