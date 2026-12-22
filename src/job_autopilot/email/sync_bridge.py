"""Ponte segura de leitura e sincronização de status com o Organizador de vagas."""

from __future__ import annotations

import asyncio
import sqlite3
from pathlib import Path
from typing import Any

_ACTIVE_STATUSES = ("INSCRITO", "EM_ANALISE", "ENTREVISTA", "PROPOSTA", "OPORTUNIDADE")


def load_active_vagas(organizador_dir: Path) -> list[dict[str, Any]]:
    """Lê vagas ativas de `vagas.db` em modo somente-leitura (URI ?mode=ro)."""
    db_path = Path(organizador_dir) / "vagas.db"
    if not db_path.is_file():
        return []

    placeholders = ", ".join("?" for _ in _ACTIVE_STATUSES)
    query = f"SELECT * FROM vagas WHERE status IN ({placeholders}) ORDER BY id DESC"

    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(query, _ACTIVE_STATUSES).fetchall()
        return [dict(row) for row in rows]
    finally:
        conn.close()


async def sync_vaga_status(
    organizador_dir: Path,
    vaga_id: int,
    new_status: str,
    nota: str,
    dry_run: bool = False,
) -> tuple[bool, str]:
    """Atualiza status no Organizador via `sync_status.py` (ou simula em dry-run)."""
    normalized_status = new_status.strip().upper()
    if dry_run:
        return (True, f"[dry-run] #{vaga_id} -> {normalized_status}")

    try:
        proc = await asyncio.create_subprocess_exec(
            "python3",
            ".agents/skills/gmail-triagem-vagas/scripts/sync_status.py",
            "--vaga-id",
            str(vaga_id),
            "--status",
            normalized_status,
            "--nota",
            nota,
            cwd=str(organizador_dir),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout_bytes, stderr_bytes = await proc.communicate()
    except OSError as exc:
        return (False, f"Erro ao executar sync_status.py: {exc}")

    stdout_text = stdout_bytes.decode("utf-8", errors="replace").strip()
    stderr_text = stderr_bytes.decode("utf-8", errors="replace").strip()

    if proc.returncode == 0:
        return (True, stdout_text or f"OK: #{vaga_id} -> {normalized_status}")

    detail = stderr_text or stdout_text or f"Código de saída {proc.returncode}"
    return (False, detail)
