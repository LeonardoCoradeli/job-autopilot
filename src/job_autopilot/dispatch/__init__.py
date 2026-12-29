"""Módulos de envio (SMTP, GitHub) e sincronização pós-envio no funil."""

from __future__ import annotations

from job_autopilot.dispatch.funnel_sync import register_sent_application
from job_autopilot.dispatch.github_commenter import post_issue_comment
from job_autopilot.dispatch.smtp_sender import build_email_message, send_email_smtp

__all__ = [
    "build_email_message",
    "post_issue_comment",
    "register_sent_application",
    "send_email_smtp",
]
