"""Extração de canais de candidatura e geração de rascunhos honestos."""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any

_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
_URL_RE = re.compile(r"https?://[^\s<>\"'\)\]]+")

_IGNORED_EMAIL_LOCALS = frozenset({"noreply", "no-reply"})
_IGNORED_EMAIL_DOMAINS = frozenset(
    {"example.com", "github.com", "users.noreply.github.com"}
)

_PORTAL_MARKERS: tuple[str, ...] = (
    "gupy.io",
    "greenhouse.io",
    "lever.co",
    "solides.com.br",
    "indeed.com",
    "linkedin.com/jobs",
    "kenoby",
    "inhire",
    "ashbyhq",
    "workable",
)

_LINKEDIN_URL = "https://linkedin.com/in/leonardocoradeli"
_GITHUB_URL = "https://github.com/LeonardoCoradeli"


def _extract_first_valid_email(body: str) -> str:
    for match in _EMAIL_RE.finditer(body or ""):
        email = match.group(0).strip(".,;:!?")
        local, _, domain = email.lower().partition("@")
        if local in _IGNORED_EMAIL_LOCALS or local.startswith(("noreply+", "no-reply+")):
            continue
        if domain in _IGNORED_EMAIL_DOMAINS:
            continue
        return email
    return ""


def _extract_first_portal_url(body: str) -> str:
    for match in _URL_RE.finditer(body or ""):
        url = match.group(0).rstrip(".,;:!?)/")
        url_lower = url.lower()
        if any(marker in url_lower for marker in _PORTAL_MARKERS):
            return url
    return ""


def extract_application_channels(body: str, issue_url: str) -> dict[str, Any]:
    """Identifica o canal principal de candidatura a partir do corpo da vaga."""
    email = _extract_first_valid_email(body)
    portal_url = _extract_first_portal_url(body)

    if email:
        return {
            "channel": "email_and_github_comment",
            "target": email,
            "portal_url": portal_url,
        }
    if portal_url:
        return {
            "channel": "manual_portal",
            "target": portal_url,
            "portal_url": portal_url,
        }
    return {
        "channel": "github_comment",
        "target": issue_url,
        "portal_url": "",
    }


def _format_matches(matches: Sequence[str]) -> str:
    unique: list[str] = []
    seen: set[str] = set()
    for item in matches:
        cleaned = str(item).strip()
        key = cleaned.lower()
        if cleaned and key not in seen:
            seen.add(key)
            unique.append(cleaned)
    return ", ".join(unique)


def build_application_drafts(
    company: str,
    title: str,
    matches: Sequence[str],
    channel: str,
    issue_url: str,
) -> dict[str, str]:
    """Gera assunto, corpo de e-mail e comentário de GitHub conforme o canal."""
    del issue_url  # Mantido na assinatura para compatibilidade com o contrato do pipeline.

    if channel == "manual_portal":
        return {"subject": "", "email_body": "", "github_comment_body": ""}

    company_clean = company.strip()
    greeting = f"Olá, equipe da {company_clean}," if company_clean else "Olá,"
    matches_text = _format_matches(matches)
    matches_line = (
        f"\nDestaques aderentes à vaga: {matches_text}." if matches_text else ""
    )
    matches_inline = f" (aderência em {matches_text})" if matches_text else ""

    experience_summary = (
        "Tenho formação em Ciência da Computação pela UNESP, experiência na RUBCUBE "
        "(React, React Native, C#/.NET, NestJS/TypeScript e SQL/Oracle) e na EJCOMP "
        "(Python, TypeScript e React)."
    )

    if channel == "email_and_github_comment":
        subject = f"Candidatura — {title} | Leonardo Coradeli"
        email_body = (
            f"{greeting}\n\n"
            f"Tenho interesse na vaga {title} e envio meu currículo em anexo para avaliação.\n"
            f"{experience_summary}{matches_line}\n\n"
            f"LinkedIn: {_LINKEDIN_URL}\n"
            f"GitHub: {_GITHUB_URL}\n\n"
            "Fico à disposição para conversar.\n"
            "Atenciosamente,\n"
            "Leonardo Coradeli"
        )
        github_comment_body = (
            f"Olá! Enviei minha candidatura e currículo para o e-mail informado na vaga ({title}).\n"
            f"{experience_summary}{matches_inline}\n"
            f"LinkedIn: {_LINKEDIN_URL} | GitHub: {_GITHUB_URL}"
        )
        return {
            "subject": subject,
            "email_body": email_body,
            "github_comment_body": github_comment_body,
        }

    company_suffix = f" ({company_clean})" if company_clean else ""
    github_comment_body = (
        f"Olá! Tenho interesse na vaga {title}{company_suffix}.\n"
        f"{experience_summary}{matches_inline}\n"
        f"LinkedIn: {_LINKEDIN_URL} | GitHub: {_GITHUB_URL}\n"
        "Fico à disposição para enviar meu currículo e conversar sobre a oportunidade."
    )
    return {
        "subject": "",
        "email_body": "",
        "github_comment_body": github_comment_body,
    }
