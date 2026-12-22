"""Parsing, classificação e ponte segura de sincronização de e-mails."""

from __future__ import annotations

from job_autopilot.email.parser import (
    ClassificationResult,
    EmailMessageSummary,
    classify_email,
    decode_mime_header,
    extract_email_body,
    is_recruitment_candidate,
    match_vaga,
)
from job_autopilot.email.sync_bridge import load_active_vagas, sync_vaga_status

__all__ = [
    "ClassificationResult",
    "EmailMessageSummary",
    "classify_email",
    "decode_mime_header",
    "extract_email_body",
    "is_recruitment_candidate",
    "load_active_vagas",
    "match_vaga",
    "sync_vaga_status",
]
