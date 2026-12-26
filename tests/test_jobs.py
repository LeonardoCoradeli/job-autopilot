"""Testes da Fase 3: mem.py match --json, gates, drafts, pipeline GitHub BR e router."""

from __future__ import annotations

import hashlib
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

from job_autopilot.agent.provider import AgentProvider, AgentReply
from job_autopilot.bridge import CommandRouter
from job_autopilot.config import Settings
from job_autopilot.jobs.drafts import (
    build_application_drafts,
    extract_application_channels,
)
from job_autopilot.jobs.gates import evaluate_gates, select_and_stage_cv
from job_autopilot.jobs.pipeline import JobsPipeline
from job_autopilot.messaging import BUCKET_STATE, InMemoryEventBus, PendingAction

ORGANIZADOR_DIR = Path("/home/coradeli/Documentos/Organizador de vagas")


class _FakeAgent(AgentProvider):
    async def ask(
        self, prompt: str, conversation_id: str | None = None
    ) -> AgentReply:
        return AgentReply(text="Ok", conversation_id=conversation_id)


class _FakeGitHubBrClient:
    def __init__(
        self,
        search_results: dict[str, list[dict[str, Any]]],
        details: dict[str, dict[str, Any]] | None = None,
    ) -> None:
        self.search_results = search_results
        self.details = details or {}
        self.search_calls: list[tuple[str, bool, int]] = []
        self.detail_calls: list[str] = []

    async def search(
        self, query: str, remote: bool = True, limit: int = 15
    ) -> list[dict[str, Any]]:
        self.search_calls.append((query, remote, limit))
        return list(self.search_results.get(query, []))

    async def detail(self, url_or_ref: str) -> dict[str, Any]:
        self.detail_calls.append(url_or_ref)
        return dict(self.details.get(url_or_ref, {}))


class TestMemPyMatchJson(unittest.TestCase):
    def test_mem_py_match_json_and_default_output(self) -> None:
        if not (ORGANIZADOR_DIR / "mem.py").is_file():
            self.skipTest(f"mem.py não encontrado em {ORGANIZADOR_DIR}")

        json_proc = subprocess.run(
            ["python3", "mem.py", "match", "Node.js TypeScript Docker", "--json"],
            cwd=str(ORGANIZADOR_DIR),
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(json_proc.returncode, 0, msg=json_proc.stderr)
        data = json.loads(json_proc.stdout)
        self.assertIsInstance(data, dict)
        for key in ("score", "direct_matches", "gaps", "alerts"):
            self.assertIn(key, data)
        self.assertIsInstance(data["score"], (int, float))
        self.assertIsInstance(data["direct_matches"], list)
        self.assertIsInstance(data["gaps"], list)
        self.assertIsInstance(data["alerts"], list)

        text_proc = subprocess.run(
            ["python3", "mem.py", "match", "Node.js TypeScript Docker"],
            cwd=str(ORGANIZADOR_DIR),
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(text_proc.returncode, 0, msg=text_proc.stderr)
        self.assertIn("Score de Aderência:", text_proc.stdout)
        self.assertIn("Matches Diretos:", text_proc.stdout)

        cnh_text_proc = subprocess.run(
            ["python3", "mem.py", "match", "Vaga Remota Python Docker"],
            cwd=str(ORGANIZADOR_DIR),
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(cnh_text_proc.returncode, 0, msg=cnh_text_proc.stderr)
        self.assertNotIn("ALERTA CNH", cnh_text_proc.stdout)

        cnh_json_proc = subprocess.run(
            ["python3", "mem.py", "match", "Vaga Remota Python Docker", "--json"],
            cwd=str(ORGANIZADOR_DIR),
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(cnh_json_proc.returncode, 0, msg=cnh_json_proc.stderr)
        cnh_data = json.loads(cnh_json_proc.stdout)
        self.assertFalse(
            any("ALERTA CNH" in str(alert) for alert in cnh_data.get("alerts", []))
        )


class TestGatesAndCvStaging(unittest.TestCase):
    def test_location_gate(self) -> None:
        remoto = evaluate_gates("Dev Node.js", "Vaga 100% remota", "Remoto")
        self.assertTrue(remoto.passed)
        self.assertEqual(remoto.location_status, "PASS")

        prudente = evaluate_gates(
            "Analista de Sistemas", "Atuação presencial", "Presidente Prudente - SP"
        )
        self.assertTrue(prudente.passed)
        self.assertEqual(prudente.location_status, "PASS")

        hibrido_mensal = evaluate_gates(
            "Dev Full Stack", "Modelo híbrido mensal em São Paulo", "São Paulo - SP"
        )
        self.assertTrue(hibrido_mensal.passed)
        self.assertEqual(hibrido_mensal.location_status, "PASS")

        hibrido_semanal = evaluate_gates(
            "Dev Backend", "Trabalho híbrido 2x por semana no escritório", "São Paulo - SP"
        )
        self.assertFalse(hibrido_semanal.passed)
        self.assertEqual(hibrido_semanal.location_status, "FAIL")

        presencial_ctba = evaluate_gates(
            "Dev Python", "Vaga presencial", "Curitiba - PR"
        )
        self.assertFalse(presencial_ctba.passed)
        self.assertEqual(presencial_ctba.location_status, "FAIL")

    def test_language_gate(self) -> None:
        entrevista_en = evaluate_gates(
            "Backend Developer", "Vaga remota com entrevista em inglês."
        )
        self.assertFalse(entrevista_en.passed)
        self.assertEqual(entrevista_en.language_status, "FAIL")

        fluent_en = evaluate_gates(
            "Software Engineer", "Remote role. Fluent English required."
        )
        self.assertFalse(fluent_en.passed)
        self.assertEqual(fluent_en.language_status, "FAIL")

        leitura_tecnica = evaluate_gates(
            "Dev Python Júnior",
            "Vaga remota. Inglês técnico para leitura de documentação.",
        )
        self.assertTrue(leitura_tecnica.passed)
        self.assertEqual(leitura_tecnica.language_status, "PASS")

    def test_cnh_gate(self) -> None:
        moto = evaluate_gates(
            "Auxiliar de Entregas", "Presidente Prudente. Exige moto própria."
        )
        self.assertFalse(moto.passed)
        self.assertEqual(moto.cnh_status, "FAIL")

        cnh_b = evaluate_gates(
            "Técnico de Suporte", "Presidente Prudente. Necessário CNH B."
        )
        self.assertTrue(cnh_b.passed)
        self.assertEqual(cnh_b.cnh_status, "PASS")

    def test_stack_vetos_angular_without_react(self) -> None:
        angular_only = evaluate_gates(
            "Desenvolvedor Angular Pleno",
            "Vaga remota para atuar com Angular 16.",
        )
        self.assertFalse(angular_only.passed)
        self.assertIn("angular", angular_only.stack_alerts)
        self.assertTrue(
            any("Angular" in reason for reason in angular_only.blocking_reasons)
        )

    def test_english_post_and_senior_title_gates(self) -> None:
        english_post = evaluate_gates(
            "Founding Backend Engineer",
            (
                "We are looking for a remote engineer. Requirements: experience with "
                "Python and distributed systems. Competitive salary and benefits. Apply now."
            ),
            "Remote",
        )
        self.assertFalse(english_post.passed)
        self.assertEqual(english_post.language_status, "FAIL")

        senior_only = evaluate_gates(
            "Senior Backend Engineer",
            "Vaga remota para atuar com Python, FastAPI e PostgreSQL.",
            "Remoto",
        )
        self.assertFalse(senior_only.passed)
        self.assertTrue(
            any("Senioridade" in reason for reason in senior_only.blocking_reasons)
        )

        junior_ok = evaluate_gates(
            "Desenvolvedor Júnior Remoto",
            "Vaga remota para atuar com Python, FastAPI e PostgreSQL.",
            "Remoto",
        )
        self.assertTrue(junior_ok.passed)

    def test_select_and_stage_cv_copies_and_renames(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            curriculo_dir = root / "curriculos"
            staging_dir = root / "staging"
            curriculo_dir.mkdir()

            (curriculo_dir / "Curriculo.pdf").write_bytes(b"%PDF-generic")
            (curriculo_dir / "Curriculo cobmais.pdf").write_bytes(b"%PDF-dotnet-oracle")

            staged_path, staged_name = select_and_stage_cv(
                title="Desenvolvedor C# / .NET Júnior",
                body="Sustentação com Oracle e SQL.",
                company="Acme Corp!",
                curriculo_dir=curriculo_dir,
                staging_dir=staging_dir,
            )

            self.assertEqual(staged_name, "Curriculo_Leonardo_Coradeli_Acme_Corp.pdf")
            dest_file = Path(staged_path)
            self.assertTrue(dest_file.is_file())
            self.assertEqual(dest_file.parent, staging_dir)
            self.assertEqual(dest_file.name, staged_name)
            self.assertEqual(dest_file.read_bytes(), b"%PDF-dotnet-oracle")


class TestDrafts(unittest.TestCase):
    def test_extract_application_channels(self) -> None:
        issue_url = "https://github.com/backend-br/vagas/issues/999"

        email_res = extract_application_channels(
            "Ignore noreply@github.com e envie CV para talentos@empresa.com.br.",
            issue_url,
        )
        self.assertEqual(email_res["channel"], "email_and_github_comment")
        self.assertEqual(email_res["target"], "talentos@empresa.com.br")

        gupy_res = extract_application_channels(
            "Inscreva-se em https://acme.gupy.io/jobs/123456",
            issue_url,
        )
        self.assertEqual(gupy_res["channel"], "manual_portal")
        self.assertEqual(gupy_res["target"], "https://acme.gupy.io/jobs/123456")

        greenhouse_res = extract_application_channels(
            "Apply at https://boards.greenhouse.io/acme/jobs/789",
            issue_url,
        )
        self.assertEqual(greenhouse_res["channel"], "manual_portal")
        self.assertEqual(
            greenhouse_res["target"], "https://boards.greenhouse.io/acme/jobs/789"
        )

        gh_res = extract_application_channels(
            "Comente nesta issue com seu GitHub e LinkedIn.",
            issue_url,
        )
        self.assertEqual(gh_res["channel"], "github_comment")
        self.assertEqual(gh_res["target"], issue_url)

    def test_build_application_drafts_honest_no_angular_rubcube(self) -> None:
        drafts = build_application_drafts(
            company="Empresa Alpha",
            title="Dev Node.js Júnior",
            matches=["Node.js", "TypeScript"],
            channel="email_and_github_comment",
            issue_url="https://github.com/backend-br/vagas/issues/104",
        )
        self.assertIn("Empresa Alpha", drafts["email_body"])
        self.assertIn("Dev Node.js Júnior", drafts["subject"])
        self.assertTrue(drafts["github_comment_body"].strip())
        self.assertIn("e-mail informado", drafts["github_comment_body"])

        combined = "\n".join(drafts.values()).lower()
        self.assertNotIn("angular", combined)
        self.assertIn("rubcube", combined)
        self.assertIn("react", combined)


class TestJobsPipeline(unittest.IsolatedAsyncioTestCase):
    async def test_pipeline_dedup_gates_score_staging_and_zero_vagas_db_writes(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            org_dir = root / "organizador"
            (org_dir / "job_scraper").mkdir(parents=True)
            curriculo_dir = root / "curriculos"
            curriculo_dir.mkdir()
            (curriculo_dir / "Curriculo.pdf").write_bytes(b"%PDF-base")
            (curriculo_dir / "Curriculo cobmais.pdf").write_bytes(b"%PDF-csharp")

            seen_url = "https://github.com/backend-br/vagas/issues/100"
            (org_dir / "job_scraper" / "seen_jobs.json").write_text(
                json.dumps({"seen": [seen_url]}),
                encoding="utf-8",
            )

            vagas_db = org_dir / "vagas.db"
            vagas_db.write_bytes(b"sqlite-sentinel-untouched")
            db_hash_before = hashlib.sha256(vagas_db.read_bytes()).hexdigest()

            url_blocked = "https://github.com/backend-br/vagas/issues/101"
            url_low_score = "https://github.com/backend-br/vagas/issues/102"
            url_email = "https://github.com/backend-br/vagas/issues/103"
            url_portal = "https://github.com/backend-br/vagas/issues/104"

            client = _FakeGitHubBrClient(
                search_results={
                    "node typescript": [
                        {"url": seen_url, "title": "Já vista"},
                        {"url": url_blocked, "title": "Dev Angular Pleno"},
                        {"url": url_low_score, "title": "Dev Go"},
                        {"url": url_email, "title": "Dev C# Júnior"},
                        {"url": url_email + "/", "title": "Dev C# Júnior"},
                        {"url": url_portal, "title": "Dev Python Júnior"},
                    ],
                },
                details={
                    url_blocked: {
                        "url": url_blocked,
                        "title": "Dev Angular Pleno",
                        "company": "Blocked Corp",
                        "location": "Remoto",
                        "body": "Vaga remota Angular sem React.",
                    },
                    url_low_score: {
                        "url": url_low_score,
                        "title": "Dev Go",
                        "company": "LowScore Ltda",
                        "location": "Remoto",
                        "body": "Vaga remota Go + Kubernetes.",
                    },
                    url_email: {
                        "url": url_email,
                        "title": "Dev C# Júnior",
                        "company": "Alpha Tech",
                        "location": "Remoto",
                        "body": "Remoto. Envie CV para rh@alphatech.com.br. SQL e .NET.",
                    },
                    url_portal: {
                        "url": url_portal,
                        "title": "Dev Python Júnior",
                        "company": "Beta Gupy",
                        "location": "Remoto",
                        "body": "Remoto. Candidate-se em https://betagupy.gupy.io/jobs/777",
                    },
                },
            )

            async def fake_matcher(job_text: str) -> dict[str, Any]:
                if "LowScore" in job_text or "Dev Go" in job_text:
                    return {
                        "score": 25.0,
                        "direct_matches": [],
                        "gaps": ["Go", "Kubernetes"],
                        "alerts": [],
                    }
                return {
                    "score": 82.0,
                    "direct_matches": [{"skill": "C#"}, {"skill": "SQL"}],
                    "gaps": ["AWS"],
                    "alerts": [],
                }

            bus = InMemoryEventBus()
            await bus.connect()
            await bus.ensure_topology()

            settings = Settings(
                project_dir=root / "autopilot",
                organizador_dir=org_dir,
                curriculo_dir=curriculo_dir,
                min_match_score=55.0,
            )
            pipeline = JobsPipeline(
                bus=bus,
                settings=settings,
                client=client,  # type: ignore[arg-type]
                matcher=fake_matcher,
            )

            summary = await pipeline.run_search(queries=["node typescript"], limit=10)
            self.assertEqual(summary["found"], 5)
            self.assertEqual(summary["skipped_seen"], 1)
            self.assertEqual(summary["blocked_gate"], 1)
            self.assertEqual(summary["below_score"], 1)
            self.assertEqual(summary["enqueued"], 2)
            self.assertEqual(summary["errors"], 0)
            self.assertEqual(summary["action_ids"], ["A1", "A2"])

            a1 = await bus.get_action("A1")
            self.assertIsNotNone(a1)
            assert a1 is not None
            self.assertEqual(a1.status, "PENDING_APPROVAL")
            self.assertEqual(a1.channel, "email_and_github_comment")
            self.assertEqual(a1.target, "rh@alphatech.com.br")
            self.assertEqual(
                a1.cv_attachment_name, "Curriculo_Leonardo_Coradeli_Alpha_Tech.pdf"
            )
            self.assertTrue(Path(a1.cv_path).is_file())
            self.assertTrue(a1.github_comment_body.strip())

            a2 = await bus.get_action("A2")
            self.assertIsNotNone(a2)
            assert a2 is not None
            self.assertEqual(a2.status, "REMINDER_ONLY")
            self.assertEqual(a2.channel, "manual_portal")
            self.assertEqual(a2.target, "https://betagupy.gupy.io/jobs/777")
            self.assertEqual(a2.cv_attachment_name, "")
            self.assertEqual(a2.github_comment_body, "")

            # Segunda rodada não deve duplicar ações já existentes
            summary2 = await pipeline.run_search(queries=["node typescript"], limit=10)
            self.assertEqual(summary2["enqueued"], 0)
            self.assertEqual(summary2["skipped_seen"], 3)
            self.assertEqual(summary2["blocked_gate"], 1)
            self.assertEqual(summary2["below_score"], 1)

            # vagas.db deve permanecer intacto (zero escrita)
            db_hash_after = hashlib.sha256(vagas_db.read_bytes()).hexdigest()
            self.assertEqual(db_hash_before, db_hash_after)


class TestRouterPhase3Commands(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.bus = InMemoryEventBus()
        await self.bus.connect()
        await self.bus.ensure_topology()
        self.settings = Settings(
            telegram_bot_token="fake-token",
            telegram_chat_id="1001",
            telegram_notify_chat_id="-100999",
        )
        self.agent = _FakeAgent()

    async def test_status_never_dumps_seen_email_hashes(self) -> None:
        for idx in range(10):
            await self.bus.kv_put(BUCKET_STATE, f"seen_email.hash_{idx:02d}", "1")

        router = CommandRouter(self.bus, self.settings, self.agent)
        txt, _ = await router.handle_message("1001", "/status")

        self.assertIn("Status do Job Autopilot:", txt)
        self.assertIn("E-mails já triados: 10", txt)
        self.assertIn("/detalhes", txt)
        self.assertNotIn("seen_email", txt)
        self.assertNotIn("hash_00", txt)

    async def test_detalhes_formats_gmail_uids_and_actions_by_status_without_hashes(self) -> None:
        for idx in range(5):
            await self.bus.kv_put(BUCKET_STATE, f"seen_email.secret_{idx}", "1")
        await self.bus.kv_put(BUCKET_STATE, "gmail_last_uid.INBOX", "420")
        await self.bus.kv_put(BUCKET_STATE, "gmail_last_uid.[Gmail]/All Mail", "999")
        await self.bus.kv_put(BUCKET_STATE, "telegram_update_offset", "12345")
        await self.bus.kv_put(
            BUCKET_STATE, "last_flush_at", "2026-12-22T13:00:00+00:00"
        )

        await self.bus.add_pending_action(
            PendingAction(
                short_id="",
                source="github_br",
                channel="email_and_github_comment",
                target="rh@empresa.com",
                company="Empresa 1",
                title="Dev Python",
                status="PENDING_APPROVAL",
            )
        )
        await self.bus.add_pending_action(
            PendingAction(
                short_id="",
                source="github_br",
                channel="manual_portal",
                target="https://empresa.gupy.io/jobs/1",
                company="Empresa 2",
                title="Dev Node",
                status="REMINDER_ONLY",
            )
        )

        router = CommandRouter(self.bus, self.settings, self.agent)
        txt, _ = await router.handle_message("1001", "/detalhes")

        self.assertIn("Diagnóstico detalhado:", txt)
        self.assertIn("PENDING_APPROVAL: 1", txt)
        self.assertIn("REMINDER_ONLY: 1", txt)
        self.assertIn("INBOX: último UID 420", txt)
        self.assertIn("[Gmail]/All Mail: último UID 999", txt)
        self.assertIn("Telegram offset: 12345", txt)
        self.assertNotIn("seen_email", txt)
        self.assertNotIn("secret_0", txt)

    async def test_buscar_calls_jobs_refresh_callback_and_formats_summary(self) -> None:
        jobs_cb = AsyncMock(
            return_value={
                "found": 12,
                "enqueued": 3,
                "blocked_gate": 4,
                "below_score": 2,
            }
        )
        router = CommandRouter(
            self.bus,
            self.settings,
            self.agent,
            jobs_refresh_callback=jobs_cb,
        )
        txt, _ = await router.handle_message("1001", "/buscar")
        jobs_cb.assert_awaited_once()
        self.assertIn("encontradas=12", txt)
        self.assertIn("enfileiradas=3", txt)
        self.assertIn("bloqueadas_gate=4", txt)
        self.assertIn("abaixo_score=2", txt)

        router_unconfigured = CommandRouter(self.bus, self.settings, self.agent)
        txt_unconf, _ = await router_unconfigured.handle_message("1001", "/buscar")
        self.assertIn("não está conectada", txt_unconf)

    async def test_ver_a1_displays_cv_attachment_and_github_comment(self) -> None:
        await self.bus.add_pending_action(
            PendingAction(
                short_id="",
                source="github_br",
                channel="email_and_github_comment",
                target="rh@acme.com.br",
                company="Acme",
                title="Dev Node.js",
                cv_path="/tmp/Curriculo_Leonardo_Coradeli_Acme.pdf",
                cv_attachment_name="Curriculo_Leonardo_Coradeli_Acme.pdf",
                draft_subject="Candidatura — Dev Node.js | Leonardo Coradeli",
                draft_body="Corpo do e-mail",
                github_comment_body="Olá! Enviei minha candidatura para o e-mail informado.",
            )
        )

        router = CommandRouter(self.bus, self.settings, self.agent)
        txt, markup = await router.handle_message("1001", "VER A1")
        self.assertIn("PDF anexo: Curriculo_Leonardo_Coradeli_Acme.pdf", txt)
        self.assertIn("Comentário GitHub (ping):", txt)
        self.assertIn(
            "Olá! Enviei minha candidatura para o e-mail informado.", txt
        )
        self.assertIsNotNone(markup)


if __name__ == "__main__":
    unittest.main()
