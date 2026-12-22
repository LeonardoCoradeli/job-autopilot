"""Worker NATS + IMAP IDLE de triagem segura de e-mails do Gmail."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import imaplib
import inspect
import json
import logging
import re
import signal
import sys
import threading
from dataclasses import asdict, is_dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from job_autopilot.config import Settings
from job_autopilot.email.imap_idle import ImapIdleClient, quote_mailbox
from job_autopilot.email.parser import (
    ClassificationResult,
    EmailMessageSummary,
    classify_email,
    is_recruitment_candidate,
)
from job_autopilot.email.sync_bridge import load_active_vagas, sync_vaga_status
from job_autopilot.messaging import (
    BUCKET_STATE,
    BaseEventBus,
    InMemoryEventBus,
    NatsJetStreamBus,
    NotificationItem,
    utc_now_iso,
)

logger = logging.getLogger("job_autopilot.email.worker")

_IMAP_MONTHS = (
    "Jan",
    "Feb",
    "Mar",
    "Apr",
    "May",
    "Jun",
    "Jul",
    "Aug",
    "Sep",
    "Oct",
    "Nov",
    "Dec",
)
_SECONDARY_CATCHUP_EVERY_CYCLES = 16
_BACKOFF_MIN_SECONDS = 5
_BACKOFF_MAX_SECONDS = 60


def message_dedup_key(message_id: str) -> str:
    """Gera chave determinística de deduplicação para Message-ID em vagas_state."""
    digest = hashlib.sha1(message_id.encode("utf-8")).hexdigest()[:16]
    return f"seen_email.{digest}"


def mailbox_uid_key(mailbox: str) -> str:
    """Gera chave NATS-safe para o último UID lido por pasta IMAP."""
    slug = re.sub(r"[^a-zA-Z0-9_-]+", "_", (mailbox or "INBOX").strip()).strip("_") or "INBOX"
    return f"gmail_last_uid.{slug}"


def _format_imap_since(days: int) -> str:
    dt = datetime.now(timezone.utc) - timedelta(days=max(1, int(days)))
    return f"{dt.day:02d}-{_IMAP_MONTHS[dt.month - 1]}-{dt.year}"


def _classification_to_dict(result: ClassificationResult | Any) -> dict[str, Any]:
    if hasattr(result, "to_dict") and callable(result.to_dict):
        return dict(result.to_dict())
    if is_dataclass(result):
        return asdict(result)
    return {
        "kind": getattr(result, "kind", ""),
        "matched_vaga_id": getattr(result, "matched_vaga_id", None),
        "matched_empresa": getattr(result, "matched_empresa", None),
        "suggested_status": getattr(result, "suggested_status", None),
        "summary": getattr(result, "summary", ""),
        "priority": getattr(result, "priority", "normal"),
        "matched_keywords": list(getattr(result, "matched_keywords", []) or []),
    }


def _call_is_recruitment_candidate(
    header: dict[str, Any],
    tracked_companies: tuple[str, ...] = (),
) -> bool:
    """Invoca is_recruitment_candidate compatível com assinatura (sender, subject) ou (header)."""
    sender = str(header.get("sender", ""))
    subject = str(header.get("subject", ""))
    sig = inspect.signature(is_recruitment_candidate)
    params = list(sig.parameters.values())

    if len(params) == 1:
        name = params[0].name
        if name == "subject":
            return bool(is_recruitment_candidate(subject))  # type: ignore[call-arg]
        if name == "sender":
            return bool(is_recruitment_candidate(sender))  # type: ignore[call-arg]
        return bool(is_recruitment_candidate(header))  # type: ignore[call-arg]

    param_names = {p.name for p in params}
    if {"sender", "subject"}.issubset(param_names):
        kwargs: dict[str, Any] = {"sender": sender, "subject": subject}
        if "tracked_companies" in param_names and tracked_companies:
            kwargs["tracked_companies"] = tracked_companies
        return bool(is_recruitment_candidate(**kwargs))
    return bool(is_recruitment_candidate(sender, subject))  # type: ignore[call-arg]


def _build_nats_bus(settings: Settings) -> NatsJetStreamBus:
    if hasattr(NatsJetStreamBus, "from_settings"):
        return NatsJetStreamBus.from_settings(settings)
    return NatsJetStreamBus(
        nats_url=settings.nats_url,
        stream_events=settings.nats_stream_events,
        stream_dlq=settings.nats_stream_dlq,
    )


class GmailWatcher:
    """Observador IMAP IDLE + triagem e publicação de eventos no barramento NATS."""

    def __init__(
        self,
        bus: BaseEventBus,
        settings: Settings,
        imap_client: Optional[ImapIdleClient] = None,
        dry_run: bool = False,
    ) -> None:
        self.bus = bus
        self.settings = settings
        self.imap_client = imap_client or ImapIdleClient(
            host=settings.gmail_imap_server,
            port=settings.gmail_imap_port,
            user=settings.gmail_user,
            password=settings.gmail_app_password,
        )
        self.dry_run = dry_run

    async def _get_seen_email_keys(self) -> set[str]:
        state = await self.bus.kv_list(BUCKET_STATE)
        return {k for k in state if k.startswith("seen_email.")}

    async def _mark_seen(self, msg: EmailMessageSummary, kind: str) -> None:
        dedup_key = message_dedup_key(msg.message_id)
        record = {
            "message_id": msg.message_id,
            "folder": msg.folder,
            "uid": msg.uid,
            "kind": kind,
            "processed_at": utc_now_iso(),
        }
        await self.bus.kv_put(
            BUCKET_STATE,
            dedup_key,
            json.dumps(record, ensure_ascii=False),
        )

    async def process_messages(
        self,
        messages: list[EmailMessageSummary],
        active_vagas: Optional[list[dict[str, Any]]] = None,
    ) -> dict[str, Any]:
        """Deduplica, classifica e despacha eventos/notificações/sincronização por mensagem."""
        if active_vagas is None:
            active_vagas = load_active_vagas(self.settings.organizador_dir)

        counts = {
            "IGNORE": 0,
            "STATUS_UPDATE": 0,
            "ACTION_REQUIRED": 0,
            "JOB_ALERT": 0,
        }
        processed = 0
        skipped_seen = 0
        synced_count = 0
        errors = 0

        for msg in messages:
            dedup_key = message_dedup_key(msg.message_id)
            if await self.bus.kv_get(BUCKET_STATE, dedup_key) is not None:
                skipped_seen += 1
                continue

            try:
                cls_res = classify_email(msg, active_vagas)
                kind = str(getattr(cls_res, "kind", "IGNORE")).strip().upper()
                cls_dict = _classification_to_dict(cls_res)
                short_hash = dedup_key.rsplit(".", 1)[-1]

                if kind == "IGNORE":
                    counts["IGNORE"] += 1
                    await self._mark_seen(msg, kind)
                    processed += 1
                    continue

                if kind == "STATUS_UPDATE":
                    counts["STATUS_UPDATE"] += 1
                    synced = False
                    matched_vaga_id = getattr(cls_res, "matched_vaga_id", None)
                    suggested_status = getattr(cls_res, "suggested_status", None)
                    summary = str(getattr(cls_res, "summary", "") or "")

                    if (
                        matched_vaga_id is not None
                        and suggested_status
                        and self.settings.gmail_sync_enabled
                        and not self.dry_run
                    ):
                        date_part = (msg.date_iso or "")[:10] or "sem data"
                        nota = f"Email ({date_part}): {msg.subject} — {summary}".strip()[:300]
                        sync_res = await sync_vaga_status(
                            self.settings.organizador_dir,
                            matched_vaga_id,
                            suggested_status,
                            nota,
                            dry_run=self.dry_run,
                        )
                        if isinstance(sync_res, tuple):
                            synced = bool(sync_res[0])
                            sync_detail = str(sync_res[1]) if len(sync_res) > 1 else ""
                        else:
                            synced = bool(sync_res)
                            sync_detail = ""

                        if synced:
                            synced_count += 1
                        else:
                            logger.warning(
                                "Falha ao sincronizar vaga #%s -> %s: %s",
                                matched_vaga_id,
                                suggested_status,
                                sync_detail,
                            )

                    await self.bus.publish(
                        "vagas.email.status_updated",
                        {
                            "email": msg.to_dict(),
                            "classification": cls_dict,
                            "synced": synced,
                            "dry_run": self.dry_run,
                        },
                        dedup_key=f"email_status:{dedup_key}",
                    )

                    empresa = getattr(cls_res, "matched_empresa", None)
                    title = (
                        f"[{empresa}] {suggested_status or 'Atualização'}: {msg.subject}"
                        if empresa
                        else f"Atualização de vaga: {msg.subject}"
                    )
                    body_lines = [
                        f"De: {msg.sender}",
                        f"Resumo: {summary}" if summary else "",
                        (
                            f"Vaga #{matched_vaga_id} -> {suggested_status}"
                            if matched_vaga_id is not None and suggested_status
                            else ""
                        ),
                    ]
                    await self.bus.enqueue_notification(
                        NotificationItem(
                            id=f"email_{short_hash}",
                            category="email",
                            title=title[:200],
                            body="\n".join(line for line in body_lines if line),
                            priority=str(getattr(cls_res, "priority", "normal") or "normal"),
                            created_at=utc_now_iso(),
                        )
                    )
                    await self._mark_seen(msg, kind)
                    processed += 1
                    continue

                if kind == "ACTION_REQUIRED":
                    counts["ACTION_REQUIRED"] += 1
                    summary = str(getattr(cls_res, "summary", "") or "")
                    empresa = getattr(cls_res, "matched_empresa", None)

                    await self.bus.publish(
                        "vagas.email.action_required",
                        {
                            "email": msg.to_dict(),
                            "classification": cls_dict,
                            "dry_run": self.dry_run,
                        },
                        dedup_key=f"email_action:{dedup_key}",
                    )

                    title = (
                        f"[{empresa}] Ação necessária: {msg.subject}"
                        if empresa
                        else f"Ação necessária (e-mail): {msg.subject}"
                    )
                    body_lines = [
                        f"De: {msg.sender}",
                        f"Resumo: {summary}" if summary else "",
                    ]
                    await self.bus.enqueue_notification(
                        NotificationItem(
                            id=f"email_{short_hash}",
                            category="lembrete",
                            title=title[:200],
                            body="\n".join(line for line in body_lines if line),
                            priority="high",
                            created_at=utc_now_iso(),
                        )
                    )
                    await self._mark_seen(msg, kind)
                    processed += 1
                    continue

                if kind == "JOB_ALERT":
                    counts["JOB_ALERT"] += 1
                    # Regra de proteção do funil: JOB_ALERT NUNCA grava em vagas.db.
                    await self.bus.publish(
                        "vagas.email.job_alert",
                        {
                            "email": msg.to_dict(),
                            "classification": cls_dict,
                            "dry_run": self.dry_run,
                        },
                        dedup_key=f"email_job:{dedup_key}",
                    )
                    await self._mark_seen(msg, kind)
                    processed += 1
                    continue

                logger.warning("Classificação desconhecida (%r) para %s", kind, msg.message_id)
                await self._mark_seen(msg, kind)
                processed += 1

            except Exception as exc:
                errors += 1
                logger.exception("Erro processando mensagem %s", msg.message_id)
                await self.bus.publish_dlq(
                    "vagas.email.process",
                    msg.to_dict(),
                    str(exc),
                    1,
                )

        return {
            "total": len(messages),
            "processed": processed,
            "skipped_seen": skipped_seen,
            "ignored": counts["IGNORE"],
            "status_updated": counts["STATUS_UPDATE"],
            "action_required": counts["ACTION_REQUIRED"],
            "job_alerts": counts["JOB_ALERT"],
            "synced": synced_count,
            "errors": errors,
        }

    def _scan_mailboxes_sync(
        self,
        since_date: str,
        include_primary: bool,
        include_secondary: bool,
        seen_keys: set[str],
        tracked_companies: tuple[str, ...] = (),
    ) -> tuple[list[EmailMessageSummary], dict[str, int], int]:
        """Executa leitura IMAP síncrona (para uso via asyncio.to_thread)."""
        mail = self.imap_client.connect()
        try:
            mailboxes_map = self.imap_client.discover_mailboxes(mail)
            targets: list[str] = []
            if include_primary:
                targets.extend(mailboxes_map.get("primary") or ["INBOX"])
            if include_secondary:
                for mb in mailboxes_map.get("secondary") or []:
                    if mb not in targets:
                        targets.append(mb)

            candidate_messages: list[EmailMessageSummary] = []
            max_uids: dict[str, int] = {}
            scanned_headers = 0
            seen_in_scan: set[str] = set()

            for mailbox in targets:
                headers = self.imap_client.fetch_headers_since(mail, mailbox, since_date)
                scanned_headers += len(headers)

                for header in headers:
                    uid_raw = str(header.get("uid", "")).strip()
                    if uid_raw.isdigit():
                        uid_val = int(uid_raw)
                        if uid_val > max_uids.get(mailbox, 0):
                            max_uids[mailbox] = uid_val

                    msg_id = str(header.get("message_id", "")).strip()
                    if not msg_id:
                        continue
                    dedup_key = message_dedup_key(msg_id)
                    if dedup_key in seen_keys or msg_id in seen_in_scan:
                        continue
                    if not _call_is_recruitment_candidate(header, tracked_companies):
                        continue

                    seen_in_scan.add(msg_id)
                    summary = self.imap_client.fetch_message_body(mail, mailbox, uid_raw)
                    candidate_messages.append(summary)

            return candidate_messages, max_uids, scanned_headers
        finally:
            self.imap_client.close(mail)

    async def _save_last_uids(self, max_uids: dict[str, int]) -> None:
        for mailbox, uid_val in max_uids.items():
            key = mailbox_uid_key(mailbox)
            prev_raw = await self.bus.kv_get(BUCKET_STATE, key)
            prev_val = int(prev_raw) if prev_raw and prev_raw.isdigit() else 0
            if uid_val > prev_val:
                await self.bus.kv_put(BUCKET_STATE, key, str(uid_val))

    async def run_catchup_scan(
        self,
        days: Optional[int] = None,
        include_secondary: bool = True,
        *,
        include_primary: bool = True,
    ) -> dict[str, Any]:
        """Varre cabeçalhos recentes, baixa apenas candidatos novos e processa retornos."""
        scan_days = self.settings.gmail_catchup_days if days is None else max(1, int(days))
        since_date = _format_imap_since(scan_days)
        active_vagas = load_active_vagas(self.settings.organizador_dir)
        tracked_companies = tuple(
            str(v["empresa"]).strip() for v in active_vagas if v.get("empresa")
        )
        seen_keys = await self._get_seen_email_keys()

        messages, max_uids, scanned_headers = await asyncio.to_thread(
            self._scan_mailboxes_sync,
            since_date,
            include_primary,
            include_secondary,
            seen_keys,
            tracked_companies,
        )

        result = await self.process_messages(messages, active_vagas=active_vagas)
        await self._save_last_uids(max_uids)
        result["scanned_headers"] = scanned_headers
        result["mailboxes_updated"] = dict(max_uids)
        return result

    def _select_idle_mailbox_sync(self, mail: imaplib.IMAP4_SSL) -> str:
        """Seleciona mailbox configurado para IDLE com fallback para \\All/INBOX."""
        preferred = self.settings.gmail_idle_mailbox or "INBOX"
        typ, _ = mail.select(quote_mailbox(preferred), readonly=True)
        if typ == "OK":
            return preferred

        discovered = self.imap_client.discover_mailboxes(mail).get("primary") or ["INBOX"]
        for candidate in discovered:
            typ, _ = mail.select(quote_mailbox(candidate), readonly=True)
            if typ == "OK":
                return candidate
        raise ConnectionError(f"Não foi possível selecionar mailbox IDLE ({preferred!r}).")

    def _fetch_incremental_sync(
        self,
        mail: imaplib.IMAP4_SSL,
        mailbox: str,
        last_uid: Optional[int],
        since_date: str,
        seen_keys: set[str],
        tracked_companies: tuple[str, ...] = (),
    ) -> tuple[list[EmailMessageSummary], Optional[int]]:
        """Busca mensagens novas acima de last_uid após push EXISTS."""
        headers = self.imap_client.fetch_headers_since(
            mail,
            mailbox,
            since_date=since_date,
            min_uid=last_uid,
        )
        max_uid = last_uid
        messages: list[EmailMessageSummary] = []
        seen_in_batch: set[str] = set()

        for header in headers:
            uid_raw = str(header.get("uid", "")).strip()
            if uid_raw.isdigit():
                uid_val = int(uid_raw)
                if max_uid is None or uid_val > max_uid:
                    max_uid = uid_val

            msg_id = str(header.get("message_id", "")).strip()
            if not msg_id:
                continue
            dedup_key = message_dedup_key(msg_id)
            if dedup_key in seen_keys or msg_id in seen_in_batch:
                continue
            if not _call_is_recruitment_candidate(header, tracked_companies):
                continue

            seen_in_batch.add(msg_id)
            messages.append(self.imap_client.fetch_message_body(mail, mailbox, uid_raw))

        # Re-seleciona mailbox em modo readonly para próximo ciclo IDLE.
        mail.select(quote_mailbox(mailbox), readonly=True)
        return messages, max_uid

    async def run_idle_loop(self, stop_event: asyncio.Event) -> None:
        """Mantém conexão IMAP IDLE contínua com catch-up no boot, push EXISTS e backoff."""
        refresh_seconds = max(1, int(self.settings.gmail_idle_refresh_minutes) * 60)
        backoff = _BACKOFF_MIN_SECONDS

        thread_stop = threading.Event()

        async def _bridge_stop() -> None:
            await stop_event.wait()
            thread_stop.set()

        bridge_task = asyncio.create_task(_bridge_stop(), name="gmail_idle_stop_bridge")

        try:
            while not stop_event.is_set():
                mail: Optional[imaplib.IMAP4_SSL] = None
                try:
                    logger.info("Executando catch-up scan inicial do Gmail...")
                    await self.run_catchup_scan(include_secondary=True)

                    if stop_event.is_set():
                        break

                    mail = await asyncio.to_thread(self.imap_client.connect)
                    active_mailbox = await asyncio.to_thread(
                        self._select_idle_mailbox_sync, mail
                    )
                    logger.info(
                        "IMAP IDLE ativo em %r (refresh=%ss)",
                        active_mailbox,
                        refresh_seconds,
                    )
                    backoff = _BACKOFF_MIN_SECONDS
                    cycle_count = 0

                    while not stop_event.is_set():
                        got_exists = await asyncio.to_thread(
                            self.imap_client.wait_idle,
                            mail,
                            refresh_seconds,
                            thread_stop,
                        )
                        if stop_event.is_set():
                            break

                        if got_exists:
                            uid_key = mailbox_uid_key(active_mailbox)
                            raw_uid = await self.bus.kv_get(BUCKET_STATE, uid_key)
                            last_uid = (
                                int(raw_uid) if raw_uid and raw_uid.isdigit() else None
                            )
                            seen_keys = await self._get_seen_email_keys()
                            since_date = _format_imap_since(self.settings.gmail_catchup_days)
                            active_vagas = load_active_vagas(self.settings.organizador_dir)
                            tracked_companies = tuple(
                                str(v["empresa"]).strip()
                                for v in active_vagas
                                if v.get("empresa")
                            )

                            new_msgs, new_max_uid = await asyncio.to_thread(
                                self._fetch_incremental_sync,
                                mail,
                                active_mailbox,
                                last_uid,
                                since_date,
                                seen_keys,
                                tracked_companies,
                            )
                            if new_msgs:
                                res = await self.process_messages(
                                    new_msgs, active_vagas=active_vagas
                                )
                                logger.info("Push EXISTS processado: %s", res)
                            if new_max_uid is not None:
                                await self._save_last_uids({active_mailbox: new_max_uid})

                        cycle_count += 1
                        if cycle_count % _SECONDARY_CATCHUP_EVERY_CYCLES == 0:
                            logger.info("Executando catch-up periódico de Spam/Lixeira...")
                            await self.run_catchup_scan(
                                include_secondary=True,
                                include_primary=False,
                            )

                except asyncio.CancelledError:
                    raise
                except (ConnectionError, TimeoutError, OSError, imaplib.IMAP4.error) as exc:
                    logger.warning(
                        "Falha IMAP/rede (%s); reconectando em %ss...",
                        exc,
                        backoff,
                    )
                except Exception:
                    logger.exception(
                        "Erro inesperado no loop IMAP IDLE; reconectando em %ss...",
                        backoff,
                    )
                finally:
                    if mail is not None:
                        await asyncio.to_thread(self.imap_client.close, mail)

                if stop_event.is_set():
                    break

                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=backoff)
                    break
                except asyncio.TimeoutError:
                    pass
                backoff = min(_BACKOFF_MAX_SECONDS, backoff * 2)
        finally:
            thread_stop.set()
            bridge_task.cancel()
            try:
                await bridge_task
            except asyncio.CancelledError:
                pass


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="job-autopilot-gmail",
        description="Worker IMAP IDLE + triagem de retornos do Gmail via NATS JetStream.",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Executa apenas uma varredura de catch-up e encerra.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Não grava atualizações no vagas.db/grafo.",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=None,
        help="Quantidade de dias retroativos para o catch-up scan.",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Nível de log (padrão: INFO).",
    )
    return parser


async def _run_cli(args: argparse.Namespace, settings: Settings) -> int:
    if not settings.gmail_user or not settings.gmail_app_password:
        print(
            "Erro: GMAIL_USER e GMAIL_APP_PASSWORD não configurados.",
            file=sys.stderr,
        )
        return 1

    bus = InMemoryEventBus() if args.dry_run else _build_nats_bus(settings)
    await bus.connect()
    await bus.ensure_topology()

    watcher = GmailWatcher(bus=bus, settings=settings, dry_run=bool(args.dry_run))
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    try:
        if args.once:
            summary = await watcher.run_catchup_scan(days=args.days, include_secondary=True)
            print(json.dumps(summary, ensure_ascii=False, indent=2))
            return 0

        await watcher.run_idle_loop(stop_event)
        return 0
    finally:
        await bus.close()


def main(argv: Optional[list[str]] = None) -> int:
    """Ponto de entrada CLI do worker Gmail."""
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


if __name__ == "__main__":
    raise SystemExit(main())
