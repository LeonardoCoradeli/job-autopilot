"""Pipeline assíncrono de busca de vagas GitHub BR, gates determinísticos e enfileiramento."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import inspect
import json
import logging
import sys
import tempfile
from collections.abc import Awaitable, Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from job_autopilot.config import Settings
from job_autopilot.jobs.drafts import build_application_drafts, extract_application_channels
from job_autopilot.jobs.gates import evaluate_gates, select_and_stage_cv
from job_autopilot.jobs.github_br import GitHubBrClient
from job_autopilot.messaging import (
    BaseEventBus,
    InMemoryEventBus,
    NatsJetStreamBus,
    NotificationItem,
    PendingAction,
    utc_now_iso,
)

logger = logging.getLogger("job_autopilot.jobs.pipeline")

DEFAULT_QUERIES: tuple[str, ...] = (
    "junior",
    "node typescript",
    "csharp dotnet",
    "python",
)


def _normalize_url(url: str) -> str:
    return url.strip().rstrip("/")


def _collect_urls_from_json(node: Any, out: set[str]) -> None:
    if isinstance(node, Mapping):
        raw_url = node.get("url")
        if isinstance(raw_url, str) and raw_url.strip():
            out.add(_normalize_url(raw_url))
        for value in node.values():
            if isinstance(value, (Mapping, list)):
                _collect_urls_from_json(value, out)
    elif isinstance(node, list):
        for item in node:
            if isinstance(item, str) and item.strip().startswith(("http://", "https://")):
                out.add(_normalize_url(item))
            elif isinstance(item, (Mapping, list)):
                _collect_urls_from_json(item, out)


def load_seen_urls(organizador_dir: Path) -> set[str]:
    """Lê `job_scraper/seen_jobs.json` em modo somente-leitura e extrai URLs normalizadas."""
    seen_path = Path(organizador_dir) / "job_scraper" / "seen_jobs.json"
    if not seen_path.is_file():
        return set()

    try:
        data = json.loads(seen_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("Falha ao ler %s: %s", seen_path, exc)
        return set()

    urls: set[str] = set()
    _collect_urls_from_json(data, urls)
    return urls


async def run_mem_match(
    organizador_dir: Path, job_text: str, timeout: float = 30.0
) -> dict[str, Any]:
    """Executa `python3 mem.py match --file <tmp> --json` e retorna o JSON parseado."""
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", suffix=".txt", delete=False
        ) as tmp:
            tmp.write(job_text)
            tmp_path = Path(tmp.name)

        proc = await asyncio.create_subprocess_exec(
            "python3",
            "mem.py",
            "match",
            "--file",
            str(tmp_path),
            "--json",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=str(organizador_dir),
        )
        try:
            stdout_b, stderr_b = await asyncio.wait_for(
                proc.communicate(), timeout=timeout
            )
        except TimeoutError as exc:
            try:
                proc.kill()
                await proc.wait()
            except ProcessLookupError:
                pass
            raise TimeoutError(f"Timeout executando mem.py match ({timeout}s)") from exc

        stdout = stdout_b.decode("utf-8", errors="replace").strip()
        stderr = stderr_b.decode("utf-8", errors="replace").strip()
        if proc.returncode != 0:
            detail = stderr or stdout or f"exit {proc.returncode}"
            raise RuntimeError(f"mem.py match falhou ({proc.returncode}): {detail}")

        parsed = json.loads(stdout)
        if not isinstance(parsed, dict):
            raise TypeError("Saída de mem.py match --json deve ser um objeto JSON.")
        return parsed
    finally:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)


def _normalize_labels(raw_labels: Any) -> list[str]:
    if not raw_labels:
        return []
    labels: list[str] = []
    for item in raw_labels:
        if isinstance(item, Mapping):
            name = str(item.get("name") or "").strip()
            if name:
                labels.append(name)
        elif item is not None:
            text = str(item).strip()
            if text:
                labels.append(text)
    return labels


def _unpack_channel(channel_info: Any, fallback_url: str) -> tuple[str, str]:
    if isinstance(channel_info, tuple) and len(channel_info) >= 2:
        channel = str(channel_info[0] or "manual_portal").strip()
        target = str(channel_info[1] or fallback_url).strip()
        return channel, target

    if isinstance(channel_info, Mapping):
        channel = str(
            channel_info.get("channel")
            or channel_info.get("primary_channel")
            or "manual_portal"
        ).strip()
        target = str(channel_info.get("target") or fallback_url).strip()
        return channel, target

    channel = str(
        getattr(channel_info, "channel", None)
        or getattr(channel_info, "primary_channel", None)
        or "manual_portal"
    ).strip()
    target = str(getattr(channel_info, "target", None) or fallback_url).strip()
    return channel, target


def _unpack_cv_result(cv_result: Any) -> tuple[str, str]:
    if not cv_result:
        return ("", "")

    if isinstance(cv_result, tuple) and len(cv_result) >= 2:
        path_str = str(cv_result[0]) if cv_result[0] else ""
        if not path_str:
            return ("", "")
        name_str = str(cv_result[1] or "") or Path(path_str).name
        return (path_str, name_str)

    if isinstance(cv_result, (Path, str)):
        path_str = str(cv_result)
        return (path_str, Path(path_str).name if path_str else "")

    if isinstance(cv_result, Mapping):
        path_val = (
            cv_result.get("cv_path")
            or cv_result.get("staged_path")
            or cv_result.get("path")
            or ""
        )
        path_str = str(path_val) if path_val else ""
        if not path_str:
            return ("", "")
        name_val = (
            cv_result.get("cv_attachment_name")
            or cv_result.get("attachment_name")
            or cv_result.get("filename")
            or ""
        )
        name_str = str(name_val) if name_val else Path(path_str).name
        return (path_str, name_str)

    path_val = (
        getattr(cv_result, "cv_path", None)
        or getattr(cv_result, "staged_path", None)
        or getattr(cv_result, "path", None)
        or ""
    )
    path_str = str(path_val) if path_val else ""
    if not path_str:
        return ("", "")
    name_val = (
        getattr(cv_result, "cv_attachment_name", None)
        or getattr(cv_result, "attachment_name", None)
        or getattr(cv_result, "filename", None)
        or ""
    )
    name_str = str(name_val) if name_val else Path(path_str).name
    return (path_str, name_str)


def _unpack_drafts_result(res: Any) -> tuple[str, str, str]:
    if isinstance(res, Mapping):
        subject = str(res.get("draft_subject") or res.get("subject") or "")
        body = str(
            res.get("draft_body")
            or res.get("email_body")
            or res.get("body")
            or ""
        )
        gh_comment = str(
            res.get("github_comment_body") or res.get("github_comment") or ""
        )
        return (subject, body, gh_comment)

    subject = str(
        getattr(res, "draft_subject", None) or getattr(res, "subject", None) or ""
    )
    body = str(
        getattr(res, "draft_body", None)
        or getattr(res, "email_body", None)
        or getattr(res, "body", None)
        or ""
    )
    gh_comment = str(
        getattr(res, "github_comment_body", None)
        or getattr(res, "github_comment", None)
        or ""
    )
    return (subject, body, gh_comment)


def _build_nats_bus(settings: Settings) -> NatsJetStreamBus:
    if hasattr(NatsJetStreamBus, "from_settings"):
        return NatsJetStreamBus.from_settings(settings)
    return NatsJetStreamBus(
        nats_url=settings.nats_url,
        stream_events=settings.nats_stream_events,
        stream_dlq=settings.nats_stream_dlq,
    )


class JobsPipeline:
    """Orquestra busca GitHub BR, gates determinísticos, match e criação de ações no NATS."""

    def __init__(
        self,
        bus: BaseEventBus,
        settings: Settings,
        client: GitHubBrClient | None = None,
        matcher: Callable[[str], Awaitable[dict[str, Any]]] | None = None,
        dry_run: bool = False,
    ) -> None:
        self.bus = bus
        self.settings = settings
        self.client = client or GitHubBrClient(
            organizador_dir=settings.organizador_dir,
            bun_bin=settings.bun_bin,
        )
        self._matcher = matcher
        self.dry_run = dry_run

    async def _match(self, job_text: str) -> dict[str, Any]:
        if self._matcher is not None:
            result = self._matcher(job_text)
            if inspect.isawaitable(result):
                return await result
            return result
        return await run_mem_match(self.settings.organizador_dir, job_text)

    async def run_search(
        self,
        queries: Sequence[str] | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        """Executa busca, aplica gates/match e enfileira ações pendentes no NATS."""
        effective_queries = tuple(queries) if queries else DEFAULT_QUERIES
        effective_limit = int(
            limit if limit is not None else self.settings.jobs_search_limit
        )

        seen_urls = load_seen_urls(self.settings.organizador_dir)
        existing_actions = await self.bus.list_actions(statuses=())
        existing_urls = {
            _normalize_url(a.url)
            for a in existing_actions
            if getattr(a, "url", "")
        }
        existing_dedup_keys = {
            a.dedup_key for a in existing_actions if getattr(a, "dedup_key", None)
        }

        batch_seen_urls: set[str] = set()
        candidates: list[dict[str, Any]] = []
        found = 0
        enqueued = 0
        blocked_gate = 0
        below_score = 0
        skipped_seen = 0
        errors = 0
        action_ids: list[str] = []

        for query in effective_queries:
            try:
                results = await self.client.search(
                    query=query, remote=True, limit=effective_limit
                )
            except Exception as exc:  # noqa: BLE001
                errors += 1
                logger.warning("Falha na busca GitHub BR (%r): %s", query, exc)
                continue

            for item in results:
                raw_url = str(item.get("url") or item.get("html_url") or "").strip()
                norm_url = _normalize_url(raw_url)
                if not norm_url:
                    continue
                if norm_url in batch_seen_urls:
                    continue
                batch_seen_urls.add(norm_url)
                found += 1

                dedup_key = f"job:{norm_url}"
                if (
                    norm_url in seen_urls
                    or norm_url in existing_urls
                    or dedup_key in existing_dedup_keys
                ):
                    skipped_seen += 1
                    continue

                candidates.append(item)

        for item in candidates:
            raw_url = str(item.get("url") or item.get("html_url") or "").strip()
            norm_url = _normalize_url(raw_url)
            dedup_key = f"job:{norm_url}"

            try:
                detail_data: dict[str, Any] = {}
                try:
                    detail_data = await self.client.detail(norm_url)
                except Exception as exc:  # noqa: BLE001
                    logger.warning(
                        "Fallback para resumo da busca (detail falhou em %s): %s",
                        norm_url,
                        exc,
                    )

                title = str(
                    detail_data.get("title") or item.get("title") or ""
                ).strip()
                company = (
                    str(
                        detail_data.get("company")
                        or item.get("company")
                        or detail_data.get("repository")
                        or item.get("repository")
                        or ""
                    ).strip()
                    or "GitHub BR"
                )
                body = str(detail_data.get("body") or item.get("body") or "")
                location = str(
                    detail_data.get("location") or item.get("location") or ""
                ).strip()
                labels = _normalize_labels(
                    detail_data.get("labels")
                    if detail_data.get("labels") is not None
                    else item.get("labels")
                )
                url = str(
                    detail_data.get("url") or detail_data.get("html_url") or raw_url
                ).strip()

                gate = evaluate_gates(title, body, location, labels)
                if not gate.passed:
                    blocked_gate += 1
                    continue

                match_res = await self._match(f"{title}\n{location}\n{body}")
                score = float(match_res.get("score", 0.0) or 0.0)
                if score < self.settings.min_match_score:
                    below_score += 1
                    continue

                channel_info = extract_application_channels(body, url)
                channel, target = _unpack_channel(channel_info, url)

                cv_path = ""
                cv_attachment_name = ""
                if channel != "manual_portal":
                    try:
                        cv_res = select_and_stage_cv(
                            title,
                            body,
                            company,
                            self.settings.curriculo_dir,
                            self.settings.project_dir / "data" / "cvs",
                        )
                        cv_path, cv_attachment_name = _unpack_cv_result(cv_res)
                    except Exception as exc:  # noqa: BLE001
                        logger.warning(
                            "Falha ao preparar CV para %s (%s): %s",
                            company,
                            norm_url,
                            exc,
                        )

                raw_matches = match_res.get("direct_matches") or []
                matches = [
                    str(m["skill"])
                    if isinstance(m, Mapping) and m.get("skill")
                    else str(m)
                    for m in raw_matches
                    if (isinstance(m, Mapping) and m.get("skill"))
                    or (isinstance(m, str) and m.strip())
                ]
                gaps = [str(g) for g in (match_res.get("gaps") or [])]
                alerts = [str(a) for a in (match_res.get("alerts") or [])]
                for stack_alert in getattr(gate, "stack_alerts", ()) or ():
                    alert_text = str(stack_alert)
                    if alert_text and alert_text not in alerts:
                        alerts.append(alert_text)

                drafts_res = build_application_drafts(
                    company=company,
                    title=title,
                    matches=matches,
                    channel=channel,
                    issue_url=url,
                )
                draft_subject, draft_body, github_comment_body = _unpack_drafts_result(
                    drafts_res
                )

                action_status = (
                    "REMINDER_ONLY"
                    if channel == "manual_portal"
                    else "PENDING_APPROVAL"
                )
                action = PendingAction(
                    short_id="",
                    source="github_br",
                    channel=channel,
                    target=target,
                    company=company,
                    title=title,
                    dedup_key=dedup_key,
                    url=url,
                    score=score,
                    matches=matches,
                    gaps=gaps,
                    alerts=alerts,
                    cv_path=cv_path,
                    cv_attachment_name=cv_attachment_name,
                    draft_subject=draft_subject,
                    draft_body=draft_body,
                    github_comment_body=github_comment_body,
                    status=action_status,
                )
                saved = await self.bus.add_pending_action(action)
                existing_urls.add(norm_url)
                existing_dedup_keys.add(dedup_key)

                await self.bus.publish(
                    "vagas.job.discovered",
                    {
                        "action_short_id": saved.short_id,
                        "source": "github_br",
                        "channel": channel,
                        "target": target,
                        "company": company,
                        "title": title,
                        "url": url,
                        "score": score,
                        "status": saved.status,
                        "dry_run": self.dry_run,
                    },
                    dedup_key=f"discovered:{dedup_key}",
                )

                url_hash = hashlib.sha1(norm_url.encode("utf-8")).hexdigest()[:12]
                clean_alerts = [a.strip() for a in alerts if a and a.strip()]
                body_lines = [
                    f"Canal: {channel} -> {target}" if target else f"Canal: {channel}"
                ]
                if matches:
                    body_lines.append(f"Matches: {', '.join(matches[:6])}")
                if gaps:
                    body_lines.append(f"Gaps: {', '.join(gaps[:4])}")
                if clean_alerts:
                    body_lines.append(f"Alertas: {'; '.join(clean_alerts)}")
                if url:
                    body_lines.append(f"Link: {url}")

                await self.bus.enqueue_notification(
                    NotificationItem(
                        id=f"job_{url_hash}",
                        category="vaga",
                        title=f"{company} — {title} ({score:.0f}%)"[:200],
                        body="\n".join(body_lines),
                        priority="high" if score >= 80.0 else "normal",
                        action_short_id=saved.short_id,
                        created_at=utc_now_iso(),
                    )
                )

                enqueued += 1
                action_ids.append(saved.short_id)

            except Exception:
                errors += 1
                logger.exception("Erro processando issue %s", norm_url)

        return {
            "found": found,
            "enqueued": enqueued,
            "blocked_gate": blocked_gate,
            "below_score": below_score,
            "skipped_seen": skipped_seen,
            "errors": errors,
            "action_ids": action_ids,
        }


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="job-autopilot-jobs",
        description="Busca de vagas GitHub BR + gates determinísticos + fila NATS.",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Executa uma rodada de busca e encerra.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Usa InMemoryEventBus sem publicar no NATS real.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Limite de resultados por query (padrão: Settings.jobs_search_limit).",
    )
    parser.add_argument(
        "--query",
        action="append",
        default=None,
        help="Query de busca no GitHub BR (pode ser repetida).",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Nível de log (padrão: INFO).",
    )
    return parser


async def _run_cli(args: argparse.Namespace, settings: Settings) -> int:
    bus: BaseEventBus = (
        InMemoryEventBus() if args.dry_run else _build_nats_bus(settings)
    )
    await bus.connect()
    await bus.ensure_topology()

    try:
        pipeline = JobsPipeline(
            bus=bus, settings=settings, dry_run=bool(args.dry_run)
        )
        summary = await pipeline.run_search(queries=args.query, limit=args.limit)
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return 0
    finally:
        await bus.close()


def main(argv: list[str] | None = None) -> int:
    """Ponto de entrada CLI do pipeline de busca de vagas."""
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
        print(f"Erro executando pipeline de vagas: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
