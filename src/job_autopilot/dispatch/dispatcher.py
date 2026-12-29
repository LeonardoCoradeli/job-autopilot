"""Core do Dispatcher de candidaturas aprovadas e CLI da Fase 4."""

from __future__ import annotations

import argparse
import asyncio
import inspect
import json
import logging
import sys
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from job_autopilot.config import Settings
from job_autopilot.dispatch.funnel_sync import register_sent_application
from job_autopilot.dispatch.github_commenter import post_issue_comment
from job_autopilot.dispatch.smtp_sender import send_email_smtp
from job_autopilot.jobs.drafts import build_application_drafts
from job_autopilot.jobs.gates import select_and_stage_cv
from job_autopilot.messaging import (
    BUCKET_STATE,
    BaseEventBus,
    InMemoryEventBus,
    NatsJetStreamBus,
    PendingAction,
    utc_now_iso,
)

logger = logging.getLogger("job_autopilot.dispatch.dispatcher")

_EXAMPLE_SENTINEL = "__EXAMPLE__"


@dataclass
class DispatchResult:
    """Resultado estruturado de um disparo (real, dry-run ou teste)."""

    ok: bool
    short_id: str
    mode: str
    email_sent_to: str = ""
    attachment_name: str = ""
    github_commented: bool = False
    vaga_db_id: int | None = None
    github_comment_preview: str = ""
    subject: str = ""
    message: str = ""
    error: str = ""


async def _maybe_await(fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    result = fn(*args, **kwargs)
    if inspect.isawaitable(result):
        return await result
    return result


def _normalize_url(url: str) -> str:
    return url.strip().rstrip("/")


def _build_nats_bus(settings: Settings) -> NatsJetStreamBus:
    if hasattr(NatsJetStreamBus, "from_settings"):
        return NatsJetStreamBus.from_settings(settings)
    return NatsJetStreamBus(
        nats_url=settings.nats_url,
        stream_events=settings.nats_stream_events,
        stream_dlq=settings.nats_stream_dlq,
    )


def _parse_int_or_zero(raw: str | None) -> int:
    if raw is None:
        return 0
    try:
        return int(str(raw).strip())
    except ValueError:
        return 0


class ApplicationDispatcher:
    """Executa disparos de candidaturas aprovadas via SMTP, `gh` e sync no funil."""

    def __init__(
        self,
        bus: BaseEventBus,
        settings: Settings,
        email_sender: Any = None,
        gh_commenter: Any = None,
        funnel_registrar: Any = None,
    ) -> None:
        self.bus = bus
        self.settings = settings
        self.email_sender = email_sender or send_email_smtp
        self.gh_commenter = gh_commenter or post_issue_comment
        self.funnel_registrar = funnel_registrar or register_sent_application

    def _ensure_staged_cv(self, action: PendingAction) -> tuple[Path | None, str]:
        """Garante que o PDF do CV esteja preparado em disco e retorna `(Path | None, nome)`."""
        if action.cv_path:
            existing = Path(action.cv_path)
            if existing.is_file():
                return (existing, action.cv_attachment_name or existing.name)

        staged_path, staged_name = select_and_stage_cv(
            action.title,
            action.draft_body,
            action.company,
            self.settings.curriculo_dir,
            self.settings.project_dir / "data" / "cvs",
        )
        return (Path(staged_path) if staged_path else None, staged_name)

    def _daily_counter_key(self, now: datetime | None = None) -> str:
        """Retorna a chave KV diária no fuso configurado (`daily_sent.YYYY-MM-DD`)."""
        tz = ZoneInfo(self.settings.notify_tz)
        if now is None:
            local_dt = datetime.now(tz)
        elif now.tzinfo is None:
            local_dt = now.replace(tzinfo=tz)
        else:
            local_dt = now.astimezone(tz)
        return f"daily_sent.{local_dt.strftime('%Y-%m-%d')}"

    async def send_test_to_self(
        self, action: PendingAction | None = None
    ) -> DispatchResult:
        """Envia um e-mail SMTP real de teste exclusivamente para `settings.gmail_user`."""
        short_id = action.short_id if action and action.short_id else "EXEMPLO"
        if not self.settings.gmail_user.strip() or not self.settings.gmail_app_password:
            return DispatchResult(
                ok=False,
                short_id=short_id,
                mode="test_self",
                error="GMAIL_USER/GMAIL_APP_PASSWORD ausentes",
            )

        if action is None:
            demo_company = "Empresa Exemplo"
            demo_title = "Desenvolvedor Backend Node.js / Python"
            demo_matches = ["TypeScript", "Node.js", "Python", "PostgreSQL", "Docker"]
            demo_url = "https://github.com/backend-br/vagas/issues/0"
            drafts = build_application_drafts(
                demo_company,
                demo_title,
                demo_matches,
                "email_and_github_comment",
                demo_url,
            )
            target_action = PendingAction(
                short_id="EXEMPLO",
                source="github_br",
                channel="email_and_github_comment",
                target=self.settings.gmail_user,
                company=demo_company,
                title=demo_title,
                url=demo_url,
                matches=demo_matches,
                draft_subject=drafts["subject"],
                draft_body=drafts["email_body"],
                github_comment_body=drafts["github_comment_body"],
            )
        else:
            target_action = action

        cv_path, att_name = self._ensure_staged_cv(target_action)

        subject = (
            target_action.draft_subject.strip()
            or f"Candidatura — {target_action.title} | Leonardo Coradeli"
        )
        body = (
            target_action.draft_body
            or target_action.github_comment_body
            or f"Candidatura para {target_action.title} na {target_action.company}."
        )
        gh_preview = target_action.github_comment_body or (
            target_action.draft_body
            if target_action.channel == "github_comment"
            else ""
        )

        test_subject = f"[TESTE] {subject}"
        real_recipient = target_action.target or "(não informado)"
        attachment_label = att_name if cv_path is not None else "(nenhum)"
        test_body = (
            "=== E-MAIL DE TESTE DO JOB AUTOPILOT ===\n"
            f"Destinatário real seria: {real_recipient}\n"
            f"Anexo PDF: {attachment_label}\n"
            "=== INÍCIO DO E-MAIL REAL ===\n\n"
            f"{body}"
        )

        try:
            await _maybe_await(
                self.email_sender,
                host=self.settings.gmail_smtp_server,
                port=self.settings.gmail_smtp_port,
                user=self.settings.gmail_user,
                password=self.settings.gmail_app_password,
                recipient=self.settings.gmail_user,
                subject=test_subject,
                body=test_body,
                attachment_path=cv_path,
                attachment_name=att_name if cv_path is not None else None,
                dry_run=False,
            )
        except Exception as exc:
            error_text = str(exc) or type(exc).__name__
            logger.exception("Falha ao enviar e-mail de teste para si mesmo")
            return DispatchResult(
                ok=False,
                short_id=target_action.short_id or "EXEMPLO",
                mode="test_self",
                email_sent_to=self.settings.gmail_user,
                attachment_name=att_name,
                github_comment_preview=gh_preview,
                subject=test_subject,
                error=error_text,
            )

        return DispatchResult(
            ok=True,
            short_id=target_action.short_id or "EXEMPLO",
            mode="test_self",
            email_sent_to=self.settings.gmail_user,
            attachment_name=att_name,
            github_comment_preview=gh_preview,
            subject=test_subject,
            message=f"E-mail de teste enviado para {self.settings.gmail_user}",
        )

    async def _is_duplicate_sent(self, action: PendingAction) -> bool:
        if action.status == "SENT":
            return True

        sent_actions = await self.bus.list_actions(statuses=("SENT",))
        norm_url = _normalize_url(action.url) if action.url else ""
        dedup_key = action.dedup_key or ""

        for sent in sent_actions:
            if action.short_id and sent.short_id == action.short_id:
                return True
            if norm_url and sent.url and _normalize_url(sent.url) == norm_url:
                return True
            if dedup_key and sent.dedup_key == dedup_key:
                return True
        return False

    async def dispatch_action(
        self, action: PendingAction, *, dry_run: bool | None = None
    ) -> DispatchResult:
        """Executa o disparo de uma `PendingAction` respeitando travas, dry-run e DLQ."""
        effective_dry_run = (
            self.settings.dispatch_dry_run if dry_run is None else dry_run
        )
        mode = "dry_run" if effective_dry_run else "live"

        if action.channel == "manual_portal":
            return DispatchResult(
                ok=False,
                short_id=action.short_id,
                mode=mode,
                error=(
                    "Canal manual_portal exige candidatura manual no portal externo "
                    f"({action.target or action.url})."
                ),
            )

        if action.channel not in ("email", "github_comment", "email_and_github_comment"):
            return DispatchResult(
                ok=False,
                short_id=action.short_id,
                mode=mode,
                error=f"Canal de disparo não suportado: {action.channel!r}",
            )

        if await self._is_duplicate_sent(action):
            return DispatchResult(
                ok=False,
                short_id=action.short_id,
                mode=mode,
                error="Candidatura já enviada anteriormente",
            )

        counter_key = self._daily_counter_key()
        current_count = 0
        if not effective_dry_run:
            current_count = _parse_int_or_zero(
                await self.bus.kv_get(BUCKET_STATE, counter_key)
            )
            if current_count >= self.settings.max_applications_per_day:
                return DispatchResult(
                    ok=False,
                    short_id=action.short_id,
                    mode=mode,
                    error="Limite diário atingido",
                )

        email_sent_to = ""
        attachment_name = ""
        github_commented = False
        vaga_db_id: int | None = None
        gh_text = ""
        subject = ""

        try:
            if action.channel in ("email", "email_and_github_comment"):
                recipient = (action.target or "").strip()
                if not recipient:
                    raise ValueError(
                        f"Destinatário de e-mail ausente para ação {action.short_id}."
                    )

                cv_path, att_name = self._ensure_staged_cv(action)
                subject = (
                    action.draft_subject.strip()
                    or f"Candidatura — {action.title} | Leonardo Coradeli"
                )

                await _maybe_await(
                    self.email_sender,
                    host=self.settings.gmail_smtp_server,
                    port=self.settings.gmail_smtp_port,
                    user=self.settings.gmail_user,
                    password=self.settings.gmail_app_password,
                    recipient=recipient,
                    subject=subject,
                    body=action.draft_body,
                    attachment_path=cv_path,
                    attachment_name=att_name if cv_path is not None else None,
                    dry_run=effective_dry_run,
                )
                email_sent_to = recipient
                attachment_name = att_name if cv_path is not None else ""

            if action.channel in ("github_comment", "email_and_github_comment"):
                gh_text = action.github_comment_body.strip()
                if not gh_text and action.channel == "github_comment":
                    gh_text = action.draft_body.strip()

                issue_url = (action.url or "").strip()
                if action.channel == "github_comment" and (not gh_text or not issue_url):
                    raise ValueError(
                        f"Comentário ou URL da issue ausente para ação {action.short_id}."
                    )

                if gh_text and issue_url:
                    gh_res = await _maybe_await(
                        self.gh_commenter,
                        issue_url,
                        gh_text,
                        gh_bin=self.settings.gh_bin,
                        dry_run=effective_dry_run,
                    )
                    if isinstance(gh_res, dict):
                        github_commented = bool(gh_res.get("commented", False))
                    elif isinstance(gh_res, bool):
                        github_commented = gh_res
                    else:
                        github_commented = not effective_dry_run

            if not effective_dry_run:
                nota_parts = [
                    f"Candidatura enviada via job-autopilot ({action.short_id}, canal={action.channel})"
                ]
                if email_sent_to:
                    nota_parts.append(f"para {email_sent_to}")
                if github_commented:
                    nota_parts.append("+ comentário GitHub")
                nota = " ".join(nota_parts)

                reg_res = await _maybe_await(
                    self.funnel_registrar,
                    self.settings.organizador_dir,
                    action,
                    nota,
                    dry_run=False,
                )
                if isinstance(reg_res, tuple) and reg_res:
                    vaga_db_id = reg_res[0]
                elif isinstance(reg_res, dict):
                    vaga_db_id = reg_res.get("vaga_db_id") or reg_res.get("vaga_id")
                elif isinstance(reg_res, int):
                    vaga_db_id = reg_res

                await self.bus.update_action_status(action.short_id, "SENT")

                latest_count = _parse_int_or_zero(
                    await self.bus.kv_get(BUCKET_STATE, counter_key)
                )
                await self.bus.kv_put(
                    BUCKET_STATE,
                    counter_key,
                    str(max(current_count, latest_count) + 1),
                )

                await self.bus.publish(
                    "vagas.dispatch.sent",
                    {
                        "action_short_id": action.short_id,
                        "company": action.company,
                        "title": action.title,
                        "channel": action.channel,
                        "target": action.target,
                        "url": action.url,
                        "email_sent_to": email_sent_to,
                        "attachment_name": attachment_name,
                        "github_commented": github_commented,
                        "vaga_db_id": vaga_db_id,
                        "sent_at": utc_now_iso(),
                    },
                    dedup_key=f"dispatch_sent:{action.short_id}",
                )

            return DispatchResult(
                ok=True,
                short_id=action.short_id,
                mode=mode,
                email_sent_to=email_sent_to,
                attachment_name=attachment_name,
                github_commented=github_commented,
                vaga_db_id=vaga_db_id,
                github_comment_preview=gh_text,
                subject=subject,
                message=(
                    f"[dry-run] Disparo simulado para {action.short_id}"
                    if effective_dry_run
                    else f"Candidatura {action.short_id} enviada com sucesso"
                ),
            )
        except Exception as exc:
            error_text = str(exc) or type(exc).__name__
            logger.exception("Falha ao despachar ação %s", action.short_id)
            try:
                await self.bus.update_action_status(
                    action.short_id, "FAILED", error_msg=error_text
                )
            except Exception:
                logger.exception(
                    "Falha ao atualizar status FAILED para %s", action.short_id
                )
            try:
                await self.bus.publish_dlq(
                    "vagas.dispatch.failed",
                    {
                        "action_short_id": action.short_id,
                        "company": action.company,
                        "title": action.title,
                        "channel": action.channel,
                        "target": action.target,
                        "url": action.url,
                        "dry_run": effective_dry_run,
                    },
                    error=error_text,
                )
            except Exception:
                logger.exception(
                    "Falha ao publicar ação %s na DLQ", action.short_id
                )
            return DispatchResult(
                ok=False,
                short_id=action.short_id,
                mode=mode,
                email_sent_to=email_sent_to,
                attachment_name=attachment_name,
                github_commented=github_commented,
                vaga_db_id=vaga_db_id,
                github_comment_preview=gh_text,
                subject=subject,
                error=error_text,
            )


def build_arg_parser() -> argparse.ArgumentParser:
    """Constrói o parser de argumentos da CLI `job-autopilot-dispatch`."""
    parser = argparse.ArgumentParser(
        prog="job-autopilot-dispatch",
        description="Dispatcher de candidaturas aprovadas (SMTP / gh CLI / vagas.db).",
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--test-self",
        nargs="?",
        const=_EXAMPLE_SENTINEL,
        default=None,
        metavar="SHORT_ID",
        help=(
            "Envia e-mail SMTP real de teste para GMAIL_USER "
            "(sem argumentos usa vaga de exemplo; com SHORT_ID usa a ação do NATS)."
        ),
    )
    group.add_argument(
        "--send",
        default=None,
        metavar="SHORT_ID",
        help="Dispara a ação aprovada pelo short_id (ex: A1).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Simula o disparo sem enviar e-mail, comentar no GitHub ou gravar no banco.",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Nível de log (padrão: INFO).",
    )
    return parser


async def _run_cli(args: argparse.Namespace, settings: Settings) -> int:
    if args.test_self == _EXAMPLE_SENTINEL:
        bus: BaseEventBus = InMemoryEventBus()
        await bus.connect()
        await bus.ensure_topology()
        try:
            dispatcher = ApplicationDispatcher(bus=bus, settings=settings)
            result = await dispatcher.send_test_to_self(None)
        finally:
            await bus.close()
        print(json.dumps(asdict(result), ensure_ascii=False, indent=2))
        return 0 if result.ok else 1

    nats_bus = _build_nats_bus(settings)
    await nats_bus.connect()
    await nats_bus.ensure_topology()
    try:
        dispatcher = ApplicationDispatcher(bus=nats_bus, settings=settings)
        if args.test_self is not None:
            sid = str(args.test_self).strip().upper()
            action = await nats_bus.get_action(sid)
            if action is None:
                print(f"Ação {sid!r} não encontrada no NATS.", file=sys.stderr)
                return 1
            result = await dispatcher.send_test_to_self(action)
        else:
            sid = str(args.send).strip().upper()
            action = await nats_bus.get_action(sid)
            if action is None:
                print(f"Ação {sid!r} não encontrada no NATS.", file=sys.stderr)
                return 1
            dry_run_override = True if args.dry_run else None
            result = await dispatcher.dispatch_action(action, dry_run=dry_run_override)
    finally:
        await nats_bus.close()

    print(json.dumps(asdict(result), ensure_ascii=False, indent=2))
    return 0 if result.ok else 1


def main(argv: list[str] | None = None) -> int:
    """Ponto de entrada CLI do Dispatcher."""
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    settings = Settings.from_env()
    try:
        return asyncio.run(_run_cli(args, settings))
    except KeyboardInterrupt:
        return 0
    except Exception as exc:  # noqa: BLE001
        print(f"Erro executando dispatcher: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
