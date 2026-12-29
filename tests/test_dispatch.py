"""Testes da Fase 4: SMTP sender, GitHub commenter, funnel sync, dispatcher e router."""

from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest
from email import message_from_bytes
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from job_autopilot.agent.provider import AgentProvider, AgentReply
from job_autopilot.bridge import CommandRouter
from job_autopilot.config import Settings
from job_autopilot.dispatch.dispatcher import ApplicationDispatcher, DispatchResult
from job_autopilot.dispatch.funnel_sync import register_sent_application
from job_autopilot.dispatch.github_commenter import (
    has_already_commented,
    post_issue_comment,
)
from job_autopilot.dispatch.smtp_sender import build_email_message, send_email_smtp
from job_autopilot.messaging import BUCKET_STATE, InMemoryEventBus, PendingAction


class _FakeAgent(AgentProvider):
    async def ask(
        self, prompt: str, conversation_id: str | None = None
    ) -> AgentReply:
        return AgentReply(text="Ok", conversation_id=conversation_id)


def _make_fake_process(
    returncode: int = 0, stdout: str = "", stderr: str = ""
) -> MagicMock:
    proc = MagicMock()
    proc.returncode = returncode
    proc.communicate = AsyncMock(
        return_value=(stdout.encode("utf-8"), stderr.encode("utf-8"))
    )
    return proc


def _create_vagas_db(db_path: Path) -> None:
    conn = sqlite3.connect(db_path)
    try:
        conn.executescript(
            """
            CREATE TABLE vagas (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                titulo TEXT NOT NULL,
                empresa TEXT NOT NULL,
                modalidade TEXT NOT NULL,
                localizacao TEXT,
                salario TEXT,
                link_candidatura TEXT,
                requisitos TEXT,
                status TEXT NOT NULL DEFAULT 'OPORTUNIDADE',
                motivo_descarte TEXT,
                notas TEXT,
                email_message_id TEXT,
                data_criacao DATETIME DEFAULT CURRENT_TIMESTAMP,
                data_atualizacao DATETIME DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE historico_status (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                vaga_id INTEGER NOT NULL,
                status_anterior TEXT,
                status_novo TEXT NOT NULL,
                observacao TEXT,
                data_mudanca DATETIME DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY(vaga_id) REFERENCES vagas(id) ON DELETE CASCADE
            );
            """
        )
        conn.commit()
    finally:
        conn.close()


class TestSmtpSender(unittest.IsolatedAsyncioTestCase):
    def test_build_email_message_with_custom_attachment_and_missing_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            pdf_path = Path(tmpdir) / "cv_base.pdf"
            pdf_bytes = b"%PDF-1.4\n%fake pdf content\n"
            pdf_path.write_bytes(pdf_bytes)

            msg = build_email_message(
                sender="leonardo@gmail.com",
                recipient="recrutamento@acme.com",
                subject="Candidatura Backend",
                body="Olá equipe Acme, segue meu currículo.",
                attachment_path=pdf_path,
                attachment_name="Curriculo_Leonardo_Coradeli_Acme.pdf",
            )

            self.assertEqual(msg["From"], "leonardo@gmail.com")
            self.assertEqual(msg["To"], "recrutamento@acme.com")
            self.assertEqual(msg["Subject"], "Candidatura Backend")

            parsed = message_from_bytes(msg.as_bytes())
            attachments = [
                part for part in parsed.walk() if part.get_content_disposition() == "attachment"
            ]
            self.assertEqual(len(attachments), 1)
            self.assertEqual(
                attachments[0].get_filename(),
                "Curriculo_Leonardo_Coradeli_Acme.pdf",
            )
            self.assertEqual(attachments[0].get_content_type(), "application/pdf")
            self.assertEqual(attachments[0].get_payload(decode=True), pdf_bytes)

            missing_path = Path(tmpdir) / "nao_existe.pdf"
            with self.assertRaises(FileNotFoundError):
                build_email_message(
                    sender="leonardo@gmail.com",
                    recipient="recrutamento@acme.com",
                    subject="Candidatura Backend",
                    body="Corpo",
                    attachment_path=missing_path,
                )

    async def test_send_email_smtp_dry_run_does_not_open_smtp_ssl(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            pdf_path = Path(tmpdir) / "cv.pdf"
            pdf_path.write_bytes(b"%PDF-1.4")

            with patch("job_autopilot.dispatch.smtp_sender.smtplib.SMTP_SSL") as smtp_cls:
                res = await send_email_smtp(
                    host="smtp.gmail.com",
                    port=465,
                    user="leonardo@gmail.com",
                    password="app-password",
                    recipient="vagas@acme.com",
                    subject="Candidatura",
                    body="Corpo",
                    attachment_path=pdf_path,
                    attachment_name="Curriculo_Leonardo_Coradeli_Acme.pdf",
                    dry_run=True,
                )

        smtp_cls.assert_not_called()
        self.assertFalse(res["sent"])
        self.assertTrue(res["dry_run"])
        self.assertEqual(res["to"], "vagas@acme.com")
        self.assertEqual(res["attachment"], "Curriculo_Leonardo_Coradeli_Acme.pdf")

    async def test_send_email_smtp_live_calls_login_and_send_message(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            pdf_path = Path(tmpdir) / "cv.pdf"
            pdf_path.write_bytes(b"%PDF-1.4")

            mock_server = MagicMock()
            mock_cm = MagicMock()
            mock_cm.__enter__.return_value = mock_server
            mock_cm.__exit__.return_value = False

            with patch(
                "job_autopilot.dispatch.smtp_sender.smtplib.SMTP_SSL",
                return_value=mock_cm,
            ) as smtp_cls:
                res = await send_email_smtp(
                    host="smtp.gmail.com",
                    port=465,
                    user="leonardo@gmail.com",
                    password="secret-password",
                    recipient="vagas@acme.com",
                    subject="Candidatura",
                    body="Segue currículo.",
                    attachment_path=pdf_path,
                    attachment_name="Curriculo_Leonardo_Coradeli_Acme.pdf",
                    dry_run=False,
                    timeout=15,
                )

        smtp_cls.assert_called_once_with("smtp.gmail.com", 465, timeout=15)
        mock_server.login.assert_called_once_with("leonardo@gmail.com", "secret-password")
        mock_server.send_message.assert_called_once()
        sent_msg = mock_server.send_message.call_args.args[0]
        self.assertEqual(sent_msg["To"], "vagas@acme.com")
        self.assertEqual(sent_msg["From"], "leonardo@gmail.com")
        self.assertTrue(res["sent"])
        self.assertFalse(res["dry_run"])


class TestGithubCommenter(unittest.IsolatedAsyncioTestCase):
    async def test_post_issue_comment_dry_run_does_not_call_gh(self) -> None:
        with patch(
            "job_autopilot.dispatch.github_commenter.asyncio.create_subprocess_exec"
        ) as exec_mock:
            res = await post_issue_comment(
                "https://github.com/backend-br/vagas/issues/123",
                "Candidatura enviada por e-mail.",
                dry_run=True,
            )

        exec_mock.assert_not_called()
        self.assertFalse(res["commented"])
        self.assertTrue(res["dry_run"])

    async def test_post_issue_comment_rejects_non_issue_urls(self) -> None:
        invalid_urls = [
            "",
            "https://github.com/backend-br/vagas",
            "https://github.com/backend-br/vagas/pull/123",
            "https://gitlab.com/acme/repo/issues/42",
        ]
        for bad_url in invalid_urls:
            with self.subTest(url=bad_url), self.assertRaises(ValueError):
                await post_issue_comment(bad_url, "Oi", dry_run=True)

    async def test_duplicate_comment_detection_skips_gh_issue_comment(self) -> None:
        issue_url = "https://github.com/backend-br/vagas/issues/555"
        comments_payload = json.dumps(
            {
                "comments": [
                    {"author": {"login": "outro-dev"}},
                    {"author": {"login": "Coradeli"}},
                ]
            }
        )

        with patch(
            "job_autopilot.dispatch.github_commenter.asyncio.create_subprocess_exec",
            side_effect=[
                _make_fake_process(0, stdout="coradeli\n"),
                _make_fake_process(0, stdout=comments_payload),
            ],
        ) as exec_mock:
            res = await post_issue_comment(
                issue_url,
                "Enviei meu CV.",
                gh_bin="gh",
                dry_run=False,
                check_duplicate=True,
            )

        self.assertFalse(res["commented"])
        self.assertTrue(res["already_commented"])
        self.assertEqual(exec_mock.call_count, 2)
        called_cmds = [call.args for call in exec_mock.call_args_list]
        self.assertFalse(any(cmd[1:3] == ("issue", "comment") for cmd in called_cmds))

        with patch(
            "job_autopilot.dispatch.github_commenter.asyncio.create_subprocess_exec",
            return_value=_make_fake_process(0, stdout=comments_payload),
        ):
            self.assertTrue(await has_already_commented(issue_url, "coradeli"))

    async def test_post_issue_comment_live_runs_gh_issue_comment(self) -> None:
        issue_url = "https://github.com/backend-br/vagas/issues/777"
        empty_comments = json.dumps({"comments": [{"author": {"login": "alguem"}}]})

        with patch(
            "job_autopilot.dispatch.github_commenter.asyncio.create_subprocess_exec",
            side_effect=[
                _make_fake_process(0, stdout="coradeli\n"),
                _make_fake_process(0, stdout=empty_comments),
                _make_fake_process(0, stdout=f"{issue_url}#issuecomment-1\n"),
            ],
        ) as exec_mock:
            res = await post_issue_comment(
                issue_url,
                "Enviei meu currículo por e-mail.",
                gh_bin="/usr/bin/gh",
                dry_run=False,
            )

        self.assertTrue(res["commented"])
        self.assertFalse(res["dry_run"])
        self.assertEqual(exec_mock.call_count, 3)
        self.assertEqual(
            exec_mock.call_args_list[2].args,
            (
                "/usr/bin/gh",
                "issue",
                "comment",
                issue_url,
                "--body",
                "Enviei meu currículo por e-mail.",
            ),
        )


class TestFunnelSync(unittest.IsolatedAsyncioTestCase):
    async def test_register_sent_application_dry_run_does_not_touch_disk(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            org_dir = Path(tmpdir)
            action = PendingAction(
                short_id="A1",
                source="github_br",
                channel="email",
                target="rh@acme.com",
                company="Acme",
                title="Dev Python",
                url="https://github.com/backend-br/vagas/issues/1",
            )
            with patch(
                "job_autopilot.dispatch.funnel_sync.sync_vaga_status",
                new_callable=AsyncMock,
            ) as sync_mock:
                vaga_id, msg = await register_sent_application(
                    org_dir, action, "nota teste", dry_run=True
                )

            self.assertIsNone(vaga_id)
            self.assertIn("dry-run", msg)
            self.assertFalse((org_dir / "vagas.db").exists())
            sync_mock.assert_not_awaited()

    async def test_register_sent_application_inserts_and_deduplicates_by_url(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            org_dir = Path(tmpdir)
            db_path = org_dir / "vagas.db"
            _create_vagas_db(db_path)

            action = PendingAction(
                short_id="A1",
                source="github_br",
                channel="email_and_github_comment",
                target="vagas@acme.com",
                company="Acme",
                title="Desenvolvedor Backend Python",
                url="https://github.com/backend-br/vagas/issues/42",
                matches=["Python", "PostgreSQL"],
            )

            with patch(
                "job_autopilot.dispatch.funnel_sync.sync_vaga_status",
                new_callable=AsyncMock,
                return_value=(True, "OK: #1 -> INSCRITO"),
            ) as sync_mock:
                vaga_id_1, msg_1 = await register_sent_application(
                    org_dir, action, "Enviado via job-autopilot", dry_run=False
                )
                vaga_id_2, msg_2 = await register_sent_application(
                    org_dir, action, "Reenvio bloqueado na tabela", dry_run=False
                )

            self.assertEqual(vaga_id_1, 1)
            self.assertEqual(vaga_id_2, 1)
            self.assertEqual(msg_1, "OK: #1 -> INSCRITO")
            self.assertEqual(msg_2, "OK: #1 -> INSCRITO")
            self.assertEqual(sync_mock.await_count, 2)
            sync_mock.assert_any_await(
                org_dir, 1, "INSCRITO", "Enviado via job-autopilot", dry_run=False
            )

            conn = sqlite3.connect(db_path)
            try:
                vagas_rows = conn.execute(
                    "SELECT id, titulo, empresa, status, link_candidatura FROM vagas"
                ).fetchall()
                hist_rows = conn.execute(
                    "SELECT vaga_id, status_anterior, status_novo FROM historico_status"
                ).fetchall()
            finally:
                conn.close()

            self.assertEqual(len(vagas_rows), 1)
            self.assertEqual(vagas_rows[0][3], "INSCRITO")
            self.assertEqual(
                vagas_rows[0][4], "https://github.com/backend-br/vagas/issues/42"
            )
            self.assertEqual(len(hist_rows), 1)
            self.assertEqual(hist_rows[0], (1, None, "INSCRITO"))


class TestApplicationDispatcher(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self._tmpdir.name)
        self.cv_file = self.tmp_path / "Curriculo_Leonardo_Coradeli_Acme.pdf"
        self.cv_file.write_bytes(b"%PDF-1.4\n%test\n")

        self.bus = InMemoryEventBus()
        await self.bus.connect()
        await self.bus.ensure_topology()

        self.settings = Settings(
            project_dir=self.tmp_path,
            organizador_dir=self.tmp_path,
            curriculo_dir=self.tmp_path,
            gmail_user="coradelileonardo@gmail.com",
            gmail_app_password="app-secret-password",
            max_applications_per_day=2,
            dispatch_dry_run=False,
        )

    async def asyncTearDown(self) -> None:
        await self.bus.close()
        self._tmpdir.cleanup()

    def _make_action(
        self,
        short_id: str = "A1",
        channel: str = "email_and_github_comment",
        status: str = "PENDING_APPROVAL",
        url: str = "https://github.com/backend-br/vagas/issues/100",
    ) -> PendingAction:
        return PendingAction(
            short_id=short_id,
            source="github_br",
            channel=channel,
            target="rh@acme.com",
            company="Acme",
            title="Dev Backend Python",
            url=url,
            status=status,
            cv_path=str(self.cv_file),
            cv_attachment_name="Curriculo_Leonardo_Coradeli_Acme.pdf",
            draft_subject="Candidatura — Dev Backend Python | Leonardo Coradeli",
            draft_body="Olá equipe Acme, segue meu currículo.",
            github_comment_body="Olá! Enviei meu currículo por e-mail.",
            dedup_key=f"github_br:{url}",
        )

    async def test_send_test_to_self_is_isolated_and_does_not_mutate_state(self) -> None:
        action = await self.bus.add_pending_action(self._make_action())
        email_mock = AsyncMock(return_value={"sent": True, "dry_run": False})
        gh_mock = AsyncMock()
        funnel_mock = AsyncMock()

        dispatcher = ApplicationDispatcher(
            bus=self.bus,
            settings=self.settings,
            email_sender=email_mock,
            gh_commenter=gh_mock,
            funnel_registrar=funnel_mock,
        )

        res = await dispatcher.send_test_to_self(action)

        self.assertTrue(res.ok)
        self.assertEqual(res.mode, "test_self")
        self.assertEqual(res.email_sent_to, self.settings.gmail_user)
        self.assertEqual(res.attachment_name, "Curriculo_Leonardo_Coradeli_Acme.pdf")
        self.assertTrue(res.subject.startswith("[TESTE] "))

        email_mock.assert_awaited_once()
        kwargs = email_mock.call_args.kwargs
        self.assertEqual(kwargs["recipient"], self.settings.gmail_user)
        self.assertTrue(kwargs["subject"].startswith("[TESTE] "))
        self.assertEqual(kwargs["attachment_path"], self.cv_file)
        self.assertEqual(kwargs["attachment_name"], "Curriculo_Leonardo_Coradeli_Acme.pdf")
        self.assertFalse(kwargs["dry_run"])

        gh_mock.assert_not_awaited()
        funnel_mock.assert_not_awaited()

        persisted = await self.bus.get_action("A1")
        assert persisted is not None
        self.assertEqual(persisted.status, "PENDING_APPROVAL")
        self.assertIsNone(
            await self.bus.kv_get(BUCKET_STATE, dispatcher._daily_counter_key())
        )

    async def test_dispatch_action_blocks_manual_portal(self) -> None:
        action = await self.bus.add_pending_action(
            self._make_action(channel="manual_portal")
        )
        email_mock = AsyncMock()
        gh_mock = AsyncMock()
        funnel_mock = AsyncMock()
        dispatcher = ApplicationDispatcher(
            bus=self.bus,
            settings=self.settings,
            email_sender=email_mock,
            gh_commenter=gh_mock,
            funnel_registrar=funnel_mock,
        )

        res = await dispatcher.dispatch_action(action, dry_run=False)

        self.assertFalse(res.ok)
        self.assertIn("manual_portal", res.error)
        email_mock.assert_not_awaited()
        gh_mock.assert_not_awaited()
        funnel_mock.assert_not_awaited()

    async def test_dispatch_action_blocks_duplicate_sent_by_status_or_url(self) -> None:
        sent_action = await self.bus.add_pending_action(
            self._make_action(
                short_id="A1",
                status="SENT",
                url="https://github.com/backend-br/vagas/issues/100",
            )
        )
        same_url_action = await self.bus.add_pending_action(
            self._make_action(
                short_id="A2",
                status="PENDING_APPROVAL",
                url="https://github.com/backend-br/vagas/issues/100/",
            )
        )
        email_mock = AsyncMock()
        dispatcher = ApplicationDispatcher(
            bus=self.bus,
            settings=self.settings,
            email_sender=email_mock,
            gh_commenter=AsyncMock(),
            funnel_registrar=AsyncMock(),
        )

        res_status = await dispatcher.dispatch_action(sent_action, dry_run=False)
        res_url = await dispatcher.dispatch_action(same_url_action, dry_run=False)

        self.assertFalse(res_status.ok)
        self.assertIn("já enviada", res_status.error)
        self.assertFalse(res_url.ok)
        self.assertIn("já enviada", res_url.error)
        email_mock.assert_not_awaited()

    async def test_dispatch_action_blocks_when_daily_limit_reached(self) -> None:
        action = await self.bus.add_pending_action(self._make_action())
        email_mock = AsyncMock()
        dispatcher = ApplicationDispatcher(
            bus=self.bus,
            settings=self.settings,
            email_sender=email_mock,
            gh_commenter=AsyncMock(),
            funnel_registrar=AsyncMock(),
        )
        await self.bus.kv_put(
            BUCKET_STATE,
            dispatcher._daily_counter_key(),
            str(self.settings.max_applications_per_day),
        )

        res = await dispatcher.dispatch_action(action, dry_run=False)

        self.assertFalse(res.ok)
        self.assertIn("Limite diário", res.error)
        email_mock.assert_not_awaited()

    async def test_dispatch_action_full_live_flow_publishes_sent_event(self) -> None:
        action = await self.bus.add_pending_action(self._make_action())
        email_mock = AsyncMock(return_value={"sent": True, "dry_run": False})
        gh_mock = AsyncMock(return_value={"commented": True, "dry_run": False})
        funnel_mock = AsyncMock(return_value=(42, "OK: #42 -> INSCRITO"))

        dispatcher = ApplicationDispatcher(
            bus=self.bus,
            settings=self.settings,
            email_sender=email_mock,
            gh_commenter=gh_mock,
            funnel_registrar=funnel_mock,
        )

        res = await dispatcher.dispatch_action(action, dry_run=False)

        self.assertTrue(res.ok)
        self.assertEqual(res.mode, "live")
        self.assertEqual(res.email_sent_to, "rh@acme.com")
        self.assertEqual(res.attachment_name, "Curriculo_Leonardo_Coradeli_Acme.pdf")
        self.assertTrue(res.github_commented)
        self.assertEqual(res.vaga_db_id, 42)

        email_mock.assert_awaited_once()
        gh_mock.assert_awaited_once_with(
            "https://github.com/backend-br/vagas/issues/100",
            "Olá! Enviei meu currículo por e-mail.",
            gh_bin=self.settings.gh_bin,
            dry_run=False,
        )
        funnel_mock.assert_awaited_once()

        updated = await self.bus.get_action("A1")
        assert updated is not None
        self.assertEqual(updated.status, "SENT")

        daily_val = await self.bus.kv_get(BUCKET_STATE, dispatcher._daily_counter_key())
        self.assertEqual(daily_val, "1")

        events = await self.bus.fetch_events("vagas.dispatch.sent", "test_dispatch_sent")
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].envelope.payload["action_short_id"], "A1")
        self.assertEqual(events[0].envelope.payload["vaga_db_id"], 42)
        await events[0].ack()

    async def test_dispatch_action_exception_marks_failed_and_publishes_dlq(self) -> None:
        action = await self.bus.add_pending_action(self._make_action())
        email_mock = AsyncMock(side_effect=RuntimeError("SMTP timeout"))
        gh_mock = AsyncMock()
        funnel_mock = AsyncMock()

        dispatcher = ApplicationDispatcher(
            bus=self.bus,
            settings=self.settings,
            email_sender=email_mock,
            gh_commenter=gh_mock,
            funnel_registrar=funnel_mock,
        )

        res = await dispatcher.dispatch_action(action, dry_run=False)

        self.assertFalse(res.ok)
        self.assertIn("SMTP timeout", res.error)

        updated = await self.bus.get_action("A1")
        assert updated is not None
        self.assertEqual(updated.status, "FAILED")
        self.assertIn("SMTP timeout", updated.error_msg)

        dlq = await self.bus.list_dlq()
        self.assertEqual(len(dlq), 1)
        self.assertEqual(dlq[0].subject, "vagas.dispatch.failed")
        self.assertEqual(dlq[0].payload["action_short_id"], "A1")
        self.assertIn("SMTP timeout", dlq[0].last_error)


class TestRouterPhase4(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.bus = InMemoryEventBus()
        await self.bus.connect()
        await self.bus.ensure_topology()
        self.settings = Settings(
            telegram_chat_id="99999",
            gmail_user="coradelileonardo@gmail.com",
            gmail_app_password="secret",
        )
        self.action = await self.bus.add_pending_action(
            PendingAction(
                short_id="A1",
                source="github_br",
                channel="email_and_github_comment",
                target="rh@acme.com",
                company="Acme",
                title="Dev Python",
                url="https://github.com/backend-br/vagas/issues/100",
                cv_attachment_name="Curriculo_Leonardo_Coradeli_Acme.pdf",
                draft_subject="Candidatura — Dev Python | Leonardo Coradeli",
                draft_body="Olá equipe.",
                github_comment_body="Olá! Enviei meu currículo.",
            )
        )

    async def asyncTearDown(self) -> None:
        await self.bus.close()

    async def test_testar_without_and_with_action_formats_html(self) -> None:
        def _fake_test_cb(act: PendingAction | None) -> DispatchResult:
            sid = act.short_id if act is not None else "EXEMPLO"
            return DispatchResult(
                ok=True,
                short_id=sid,
                mode="test_self",
                email_sent_to="coradelileonardo@gmail.com",
                attachment_name="Curriculo_Leonardo_Coradeli_Acme.pdf",
                github_comment_preview="Ping GitHub de teste\nLinha 2",
                subject=f"[TESTE] Candidatura {sid}",
            )

        test_cb = AsyncMock(side_effect=_fake_test_cb)
        router = CommandRouter(
            bus=self.bus,
            settings=self.settings,
            agent=_FakeAgent(),
            test_dispatch_callback=test_cb,
        )

        msg_default, markup_default = await router.handle_message("99999", "/testar")
        self.assertIsNone(markup_default)
        test_cb.assert_awaited_with(None)
        self.assertIn("<code>coradelileonardo@gmail.com</code>", msg_default)
        self.assertIn("<code>Curriculo_Leonardo_Coradeli_Acme.pdf</code>", msg_default)
        self.assertIn("<blockquote expandable>Ping GitHub de teste", msg_default)

        msg_a1, _ = await router.handle_message("99999", "/testar A1")
        self.assertEqual(test_cb.await_count, 2)
        second_arg = test_cb.await_args_list[1].args[0]
        self.assertIsNotNone(second_arg)
        self.assertEqual(second_arg.short_id, "A1")
        self.assertIn("[TESTE] Candidatura A1", msg_a1)
        self.assertIn("<blockquote expandable>Ping GitHub de teste", msg_a1)

    async def test_callback_test_a1(self) -> None:
        test_cb = AsyncMock(
            return_value=DispatchResult(
                ok=True,
                short_id="A1",
                mode="test_self",
                email_sent_to="coradelileonardo@gmail.com",
                attachment_name="Curriculo_Leonardo_Coradeli_Acme.pdf",
                github_comment_preview="Olá! Enviei meu currículo.",
                subject="[TESTE] Candidatura — Dev Python",
            )
        )
        router = CommandRouter(
            bus=self.bus,
            settings=self.settings,
            agent=_FakeAgent(),
            test_dispatch_callback=test_cb,
        )

        toast, html_msg = await router.handle_callback("99999", "test:A1")
        self.assertEqual(toast, "Teste A1")
        self.assertIn("<code>coradelileonardo@gmail.com</code>", html_msg)
        self.assertIn("<code>Curriculo_Leonardo_Coradeli_Acme.pdf</code>", html_msg)
        self.assertIn("<blockquote expandable>Olá! Enviei meu currículo.</blockquote>", html_msg)
        test_cb.assert_awaited_once()
        self.assertEqual(test_cb.await_args.args[0].short_id, "A1")

    async def test_sim_a1_formats_dispatch_result_success_and_error(self) -> None:
        dispatch_cb = AsyncMock(
            side_effect=[
                DispatchResult(
                    ok=True,
                    short_id="A1",
                    mode="live",
                    email_sent_to="rh@acme.com",
                    attachment_name="Curriculo_Leonardo_Coradeli_Acme.pdf",
                    github_commented=True,
                    vaga_db_id=77,
                ),
                DispatchResult(
                    ok=False,
                    short_id="A1",
                    mode="live",
                    error="Limite diário atingido",
                ),
            ]
        )
        router = CommandRouter(
            bus=self.bus,
            settings=self.settings,
            agent=_FakeAgent(),
            dispatch_callback=dispatch_cb,
        )

        ok_msg, _ = await router.handle_message("99999", "SIM A1")
        self.assertIn("• A1: despachada", ok_msg)
        self.assertIn("e-mail para <code>rh@acme.com</code>", ok_msg)
        self.assertIn("PDF <code>Curriculo_Leonardo_Coradeli_Acme.pdf</code>", ok_msg)
        self.assertIn("comentou no GitHub", ok_msg)
        self.assertIn("vagas.db <code>#77</code>", ok_msg)

        err_msg, _ = await router.handle_message("99999", "SIM A1")
        self.assertIn("• A1: erro ao despachar (Limite diário atingido)", err_msg)


if __name__ == "__main__":
    unittest.main()
