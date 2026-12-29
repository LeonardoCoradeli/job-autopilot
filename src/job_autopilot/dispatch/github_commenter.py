"""Publicação idempotente de comentários em issues do GitHub via CLI `gh`."""

from __future__ import annotations

import asyncio
import json
import re
from typing import Any

_ISSUE_URL_RE = re.compile(
    r"^https?://github\.com/[^/]+/[^/]+/issues/\d+(?:[/?#].*)?$"
)


async def get_gh_username(gh_bin: str = "gh") -> str | None:
    """Obtém o login autenticado no `gh` CLI ou retorna `None` em caso de falha."""
    try:
        proc = await asyncio.create_subprocess_exec(
            gh_bin,
            "api",
            "user",
            "--jq",
            ".login",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout_bytes, _ = await proc.communicate()
    except OSError:
        return None

    if proc.returncode != 0:
        return None

    login = stdout_bytes.decode("utf-8", errors="replace").strip()
    return login or None


async def has_already_commented(
    issue_url: str, username: str, gh_bin: str = "gh"
) -> bool:
    """Verifica se `username` já possui comentário na issue informada."""
    if not username:
        return False

    try:
        proc = await asyncio.create_subprocess_exec(
            gh_bin,
            "issue",
            "view",
            issue_url,
            "--json",
            "comments",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout_bytes, _ = await proc.communicate()
    except OSError:
        return False

    if proc.returncode != 0:
        return False

    try:
        payload = json.loads(stdout_bytes.decode("utf-8", errors="replace"))
    except json.JSONDecodeError:
        return False

    if not isinstance(payload, dict):
        return False

    comments = payload.get("comments")
    if not isinstance(comments, list):
        return False

    target_login = username.lower()
    for comment in comments:
        if not isinstance(comment, dict):
            continue
        author = comment.get("author")
        if not isinstance(author, dict):
            continue
        login = str(author.get("login") or "").lower()
        if login == target_login:
            return True

    return False


async def post_issue_comment(
    issue_url: str,
    body: str,
    *,
    gh_bin: str = "gh",
    dry_run: bool = False,
    check_duplicate: bool = True,
) -> dict[str, Any]:
    """Valida a URL da issue, evita duplicidade e publica comentário via `gh`."""
    if not issue_url or not _ISSUE_URL_RE.match(issue_url):
        raise ValueError(f"URL de issue do GitHub inválida: {issue_url!r}")

    if dry_run:
        return {"commented": False, "dry_run": True, "url": issue_url}

    if check_duplicate:
        username = await get_gh_username(gh_bin=gh_bin)
        if username and await has_already_commented(
            issue_url, username, gh_bin=gh_bin
        ):
            return {
                "commented": False,
                "already_commented": True,
                "url": issue_url,
            }

    try:
        proc = await asyncio.create_subprocess_exec(
            gh_bin,
            "issue",
            "comment",
            issue_url,
            "--body",
            body,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout_bytes, stderr_bytes = await proc.communicate()
    except OSError as exc:
        raise RuntimeError(f"Erro ao executar {gh_bin}: {exc}") from exc

    if proc.returncode != 0:
        stderr_text = stderr_bytes.decode("utf-8", errors="replace").strip()
        stdout_text = stdout_bytes.decode("utf-8", errors="replace").strip()
        detail = stderr_text or stdout_text or f"Código de saída {proc.returncode}"
        raise RuntimeError(f"Falha ao comentar na issue {issue_url}: {detail}")

    return {"commented": True, "dry_run": False, "url": issue_url}
