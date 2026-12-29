"""Envio assíncrono de candidaturas por e-mail via SMTP SSL (100% stdlib)."""

from __future__ import annotations

import asyncio
import smtplib
from email.message import EmailMessage
from pathlib import Path
from typing import Any


def build_email_message(
    sender: str,
    recipient: str,
    subject: str,
    body: str,
    attachment_path: Path | None = None,
    attachment_name: str | None = None,
) -> EmailMessage:
    """Constrói um `EmailMessage` UTF-8 com anexo PDF opcional."""
    msg = EmailMessage()
    msg["From"] = sender
    msg["To"] = recipient
    msg["Subject"] = subject
    msg.set_content(body, subtype="plain", charset="utf-8")

    if attachment_path is not None:
        resolved_path = Path(attachment_path)
        if not resolved_path.is_file():
            raise FileNotFoundError(f"Arquivo de anexo não encontrado: {resolved_path}")
        filename = attachment_name or resolved_path.name
        msg.add_attachment(
            resolved_path.read_bytes(),
            maintype="application",
            subtype="pdf",
            filename=filename,
        )

    return msg


async def send_email_smtp(
    host: str,
    port: int,
    user: str,
    password: str,
    recipient: str,
    subject: str,
    body: str,
    attachment_path: Path | None = None,
    attachment_name: str | None = None,
    dry_run: bool = False,
    timeout: int = 30,
) -> dict[str, Any]:
    """Envia e-mail via `smtplib.SMTP_SSL` em thread separada (ou simula em dry-run)."""
    resolved_attachment = Path(attachment_path) if attachment_path is not None else None
    filename = (
        (attachment_name or resolved_attachment.name)
        if resolved_attachment is not None
        else None
    )

    msg = build_email_message(
        sender=user,
        recipient=recipient,
        subject=subject,
        body=body,
        attachment_path=resolved_attachment,
        attachment_name=attachment_name,
    )

    if dry_run:
        return {
            "sent": False,
            "dry_run": True,
            "to": recipient,
            "subject": subject,
            "attachment": filename,
        }

    if not user or not user.strip() or not password:
        raise ValueError("Credenciais SMTP (user e password) são obrigatórias para envio.")

    def _send_sync() -> None:
        with smtplib.SMTP_SSL(host, int(port), timeout=timeout) as server:
            server.login(user, password)
            server.send_message(msg)

    await asyncio.to_thread(_send_sync)

    return {
        "sent": True,
        "dry_run": False,
        "to": recipient,
        "subject": subject,
        "attachment": filename,
    }
