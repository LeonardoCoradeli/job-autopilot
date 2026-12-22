"""Cliente IMAP4_SSL somente leitura com suporte a IMAP IDLE (RFC 2177)."""

from __future__ import annotations

import email
import imaplib
import logging
import re
import select
import threading
import time
from email.utils import parsedate_to_datetime
from typing import Any

from job_autopilot.email.parser import (
    EmailMessageSummary,
    decode_mime_header,
    extract_email_body,
)

logger = logging.getLogger(__name__)

_LIST_LINE_RE = re.compile(r'^\(([^)]*)\)\s+(?:"([^"]+)"|NIL)\s+(.*)$')
_UID_RE = re.compile(rb"UID\s+(\d+)", re.IGNORECASE)
_EXISTS_RE = re.compile(rb"^\*\s+\d+\s+EXISTS\b", re.IGNORECASE)
_FETCH_BATCH_SIZE = 80


def quote_mailbox(mailbox: str) -> str:
    """Envolve nomes de pasta com espaço em aspas duplas para o protocolo IMAP."""
    name = (mailbox or "INBOX").strip()
    if len(name) >= 2 and name.startswith('"') and name.endswith('"'):
        return name
    if " " in name:
        escaped = name.replace('"', '\\"')
        return f'"{escaped}"'
    return name


def _parse_date_iso(raw_date: str | None) -> str:
    """Converte cabeçalho Date RFC 2822 para ISO-8601 (ou retorna texto limpo)."""
    if not raw_date:
        return ""
    cleaned = raw_date.strip()
    if not cleaned:
        return ""
    try:
        dt = parsedate_to_datetime(cleaned)
        return dt.isoformat()
    except (TypeError, ValueError, IndexError):
        return cleaned


def _extract_uid(meta_bytes: bytes | str) -> str | None:
    """Extrai o UID numérico dos metadados retornados pelo comando FETCH."""
    raw = meta_bytes.encode("ascii", errors="ignore") if isinstance(meta_bytes, str) else meta_bytes
    match = _UID_RE.search(raw)
    if not match:
        return None
    return match.group(1).decode("ascii")


def _decode_list_entry(raw_entry: Any) -> str:
    if isinstance(raw_entry, bytes):
        return raw_entry.decode("utf-8", errors="replace")
    if isinstance(raw_entry, tuple) and raw_entry:
        first = raw_entry[0]
        if isinstance(first, bytes):
            return first.decode("utf-8", errors="replace")
        return str(first)
    return str(raw_entry)


def _has_buffered_data(mail: imaplib.IMAP4_SSL, sock: Any) -> bool:
    """Verifica se há dados já lidos em _readbuf ou no buffer SSL antes do select."""
    readbuf = getattr(mail, "_readbuf", None)
    if isinstance(readbuf, (list, tuple)) and any(readbuf):
        return True
    pending_fn = getattr(sock, "pending", None)
    if callable(pending_fn):
        try:
            if int(pending_fn()) > 0:
                return True
        except Exception:  # noqa: BLE001, S110
            pass
    return False


class ImapIdleClient:
    """Cliente IMAP4_SSL somente leitura com BODY.PEEK e suporte a RFC 2177 IDLE."""

    def __init__(self, host: str, port: int, user: str, password: str) -> None:
        self.host = host
        self.port = int(port)
        self.user = user
        self.password = password

    def connect(self) -> imaplib.IMAP4_SSL:
        """Abre conexão TLS e autentica no servidor IMAP."""
        if not self.user or not self.password:
            raise ValueError("Credenciais IMAP (GMAIL_USER / GMAIL_APP_PASSWORD) ausentes.")
        mail = imaplib.IMAP4_SSL(self.host, self.port, timeout=30)
        mail.login(self.user, self.password)
        return mail

    def close(self, mail: imaplib.IMAP4_SSL | None) -> None:
        """Encerra conexão IMAP de forma segura sem propagar exceções."""
        if mail is None:
            return
        try:
            mail.logout()
        except Exception:  # noqa: BLE001
            try:
                shutdown = getattr(mail, "shutdown", None)
                if callable(shutdown):
                    shutdown()
            except Exception:  # noqa: BLE001, S110
                pass

    def discover_mailboxes(self, mail: imaplib.IMAP4_SSL) -> dict[str, list[str]]:
        """Descobre pastas IMAP separando 'primary' (\\All/INBOX) e 'secondary' (Spam/Lixeira)."""
        primary: list[str] = []
        secondary: list[str] = []
        seen: set[str] = set()

        status, items = mail.list()
        if status != "OK" or not items:
            return {"primary": ["INBOX"], "secondary": []}

        for item in items:
            if not item:
                continue
            line = _decode_list_entry(item).strip()
            match = _LIST_LINE_RE.match(line)
            if not match:
                continue

            flags_str, _delim, raw_name = match.groups()
            flags_lower = {flag.strip().lower() for flag in flags_str.split() if flag.strip()}
            if "\\noselect" in flags_lower:
                continue

            clean_name = raw_name.strip().strip('"').replace('\\"', '"')
            if not clean_name or clean_name in seen:
                continue

            name_lower = clean_name.lower()
            is_primary = "\\all" in flags_lower or clean_name.upper() == "INBOX"
            is_secondary = (
                "\\junk" in flags_lower
                or "\\trash" in flags_lower
                or "spam" in name_lower
                or "lixeira" in name_lower
            )

            if is_primary:
                seen.add(clean_name)
                primary.append(clean_name)
            elif is_secondary:
                seen.add(clean_name)
                secondary.append(clean_name)

        if not primary:
            primary.append("INBOX")

        return {"primary": primary, "secondary": secondary}

    def fetch_headers_since(
        self,
        mail: imaplib.IMAP4_SSL,
        mailbox: str,
        since_date: str,
        min_uid: int | None = None,
    ) -> list[dict[str, Any]]:
        """Busca apenas cabeçalhos via BODY.PEEK sem marcar mensagens como lidas."""
        typ, _ = mail.select(quote_mailbox(mailbox), readonly=True)
        if typ != "OK":
            return []

        if min_uid is not None:
            typ, data = mail.uid("SEARCH", None, "UID", f"{min_uid + 1}:*")
        else:
            typ, data = mail.uid("SEARCH", None, "SINCE", since_date)

        if typ != "OK" or not data or not data[0]:
            return []

        raw_uids = data[0].split() if isinstance(data[0], (bytes, str)) else []
        uids: list[str] = []
        for raw_uid in raw_uids:
            uid_str = raw_uid.decode("ascii", errors="ignore") if isinstance(raw_uid, bytes) else str(raw_uid)
            uid_str = uid_str.strip()
            if not uid_str.isdigit():
                continue
            if min_uid is not None and int(uid_str) <= min_uid:
                continue
            uids.append(uid_str)

        if not uids:
            return []

        headers: list[dict[str, Any]] = []
        for idx in range(0, len(uids), _FETCH_BATCH_SIZE):
            batch_uids = uids[idx : idx + _FETCH_BATCH_SIZE]
            batch_arg = ",".join(batch_uids)
            ftyp, fdata = mail.uid(
                "FETCH",
                batch_arg,
                "(BODY.PEEK[HEADER.FIELDS (SUBJECT FROM DATE MESSAGE-ID)])",
            )
            if ftyp != "OK" or not fdata:
                continue

            for item in fdata:
                if not isinstance(item, tuple) or len(item) < 2:
                    continue
                meta_bytes, header_bytes = item[0], item[1]
                if not isinstance(header_bytes, (bytes, bytearray)):
                    continue

                uid_str = _extract_uid(meta_bytes)
                if uid_str is None:
                    if len(batch_uids) == 1:
                        uid_str = batch_uids[0]
                    else:
                        continue

                if min_uid is not None and uid_str.isdigit() and int(uid_str) <= min_uid:
                    continue

                msg = email.message_from_bytes(bytes(header_bytes))
                message_id = (msg.get("Message-ID") or "").strip() or f"{mailbox}:{uid_str}"
                headers.append(
                    {
                        "uid": uid_str,
                        "folder": mailbox,
                        "message_id": message_id,
                        "sender": decode_mime_header(msg.get("From")),
                        "subject": decode_mime_header(msg.get("Subject")),
                        "date_iso": _parse_date_iso(msg.get("Date")),
                    }
                )

        return headers

    def fetch_message_body(
        self,
        mail: imaplib.IMAP4_SSL,
        mailbox: str,
        uid: str,
    ) -> EmailMessageSummary:
        """Baixa o corpo completo da mensagem via BODY.PEEK[] sem alterar flags."""
        typ, _ = mail.select(quote_mailbox(mailbox), readonly=True)
        if typ != "OK":
            raise RuntimeError(f"Falha ao selecionar mailbox {mailbox!r}: status={typ}")

        ftyp, fdata = mail.uid("FETCH", str(uid), "(BODY.PEEK[])")
        if ftyp != "OK" or not fdata:
            raise RuntimeError(f"Falha ao buscar corpo UID {uid} em {mailbox!r}: status={ftyp}")

        raw_email: bytes | None = None
        for item in fdata:
            if isinstance(item, tuple) and len(item) >= 2 and isinstance(item[1], (bytes, bytearray)):
                raw_email = bytes(item[1])
                break

        if raw_email is None:
            raise RuntimeError(f"Payload RFC822 vazio para UID {uid} em {mailbox!r}")

        msg = email.message_from_bytes(raw_email)
        message_id = (msg.get("Message-ID") or "").strip() or f"{mailbox}:{uid}"
        sender = decode_mime_header(msg.get("From"))
        subject = decode_mime_header(msg.get("Subject"))
        date_iso = _parse_date_iso(msg.get("Date"))
        body_text = extract_email_body(msg)

        return EmailMessageSummary(
            message_id=message_id,
            uid=str(uid),
            folder=mailbox,
            sender=sender,
            subject=subject,
            date_iso=date_iso,
            body_text=body_text,
        )

    def wait_idle(
        self,
        mail: imaplib.IMAP4_SSL,
        timeout_seconds: int = 900,
        stop_event: threading.Event | None = None,
    ) -> bool:
        """Executa RFC 2177 IMAP IDLE até '* <N> EXISTS', timeout ou stop_event."""
        if stop_event is not None and stop_event.is_set():
            return False

        sock = mail.socket()
        if sock is None:
            raise ConnectionError("Socket IMAP indisponível para iniciar IDLE.")

        try:
            raw_tag = mail._new_tag()
            tag_bytes = raw_tag.encode("ascii") if isinstance(raw_tag, str) else raw_tag
            mail.send(tag_bytes + b" IDLE\r\n")

            while True:
                line = mail.readline()
                if not line:
                    raise ConnectionError("Conexão IMAP encerrada (EOF) ao aguardar '+ idling'.")
                if line.startswith(b"+"):
                    break
                if line.startswith(tag_bytes + b" "):
                    if isinstance(getattr(mail, "tagged_commands", None), dict):
                        mail.tagged_commands.pop(raw_tag, None)
                    msg = line.decode("utf-8", errors="replace").strip()
                    raise ConnectionError(f"Servidor IMAP rejeitou IDLE: {msg}")

            deadline = time.monotonic() + max(0, int(timeout_seconds))
            found_exists = False

            while True:
                if stop_event is not None and stop_event.is_set():
                    break

                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break

                if not _has_buffered_data(mail, sock):
                    wait_slice = min(1.0, remaining)
                    readable, _, _ = select.select([sock], [], [], wait_slice)
                    if not readable:
                        continue

                line = mail.readline()
                if not line:
                    raise ConnectionError("Conexão IMAP encerrada (EOF) durante espera IDLE.")
                if _EXISTS_RE.match(line):
                    found_exists = True
                    break

            mail.send(b"DONE\r\n")
            while True:
                line = mail.readline()
                if not line:
                    raise ConnectionError("Conexão IMAP encerrada (EOF) após envio de DONE.")
                if not found_exists and _EXISTS_RE.match(line):
                    found_exists = True
                if line.startswith(tag_bytes + b" "):
                    if isinstance(getattr(mail, "tagged_commands", None), dict):
                        mail.tagged_commands.pop(raw_tag, None)
                    rest = line[len(tag_bytes) + 1 :].lstrip().upper()
                    if rest.startswith(b"OK"):
                        break
                    msg = line.decode("utf-8", errors="replace").strip()
                    raise ConnectionError(f"Erro ao finalizar IMAP IDLE com DONE: {msg}")

            if stop_event is not None and stop_event.is_set():
                return False
            return found_exists
        except ConnectionError:
            raise
        except (OSError, ValueError, imaplib.IMAP4.error) as exc:
            raise ConnectionError(f"Falha de socket/IMAP durante IDLE: {exc}") from exc
