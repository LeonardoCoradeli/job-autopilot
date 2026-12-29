"""Sincronização pós-envio de candidaturas no `vagas.db` e no grafo SQLite."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from job_autopilot.email.sync_bridge import sync_vaga_status
from job_autopilot.messaging.models import PendingAction


def _infer_modalidade(action: PendingAction) -> str:
    """Infere modalidade para inserção em `vagas.db` mantendo `REMOTO` como padrão."""
    text = f"{action.title} {' '.join(action.alerts)}".lower()
    if "híbrido" in text or "hibrido" in text:
        return "HIBRIDO"
    if "presencial" in text:
        return "PRESENCIAL"
    return "REMOTO"


async def register_sent_application(
    organizador_dir: Path,
    action: PendingAction,
    nota: str,
    dry_run: bool = False,
) -> tuple[int | None, str]:
    """Registra candidatura enviada em `vagas.db` (`INSCRITO`) e sincroniza o grafo."""
    if dry_run:
        return (None, "[dry-run] não gravado em vagas.db")

    org_dir = Path(organizador_dir)
    db_path = org_dir / "vagas.db"
    if not db_path.is_file():
        return (None, "vagas.db não encontrado")

    url = (action.url or "").strip()
    company = (action.company or "").strip()
    title = (action.title or "").strip()
    modalidade = _infer_modalidade(action)
    requisitos = ", ".join(item for item in action.matches if item)

    conn = sqlite3.connect(db_path)
    try:
        conn.row_factory = sqlite3.Row
        existing = None
        if url:
            existing = conn.execute(
                "SELECT id FROM vagas WHERE link_candidatura = ? ORDER BY id DESC LIMIT 1",
                (url,),
            ).fetchone()

        if existing is None and company and title:
            existing = conn.execute(
                """
                SELECT id FROM vagas
                WHERE LOWER(empresa) = LOWER(?) AND LOWER(titulo) = LOWER(?)
                ORDER BY id DESC LIMIT 1
                """,
                (company, title),
            ).fetchone()

        if existing is not None:
            vaga_id = int(existing["id"])
        else:
            cursor = conn.execute(
                """
                INSERT INTO vagas (
                    titulo, empresa, modalidade, localizacao, salario,
                    link_candidatura, requisitos, status, motivo_descarte,
                    notas, email_message_id, data_criacao, data_atualizacao
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'INSCRITO', '', ?, '', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                """,
                (
                    title or "Cargo não especificado",
                    company or "Empresa não informada",
                    modalidade,
                    "Remoto" if modalidade == "REMOTO" else "",
                    "",
                    url,
                    requisitos,
                    nota,
                ),
            )
            if cursor.lastrowid is None:
                raise RuntimeError("Falha ao obter ID da vaga inserida em vagas.db.")
            vaga_id = int(cursor.lastrowid)

            conn.execute(
                """
                INSERT INTO historico_status (vaga_id, status_anterior, status_novo, observacao)
                VALUES (?, NULL, 'INSCRITO', ?)
                """,
                (vaga_id, nota),
            )
            conn.commit()
    finally:
        conn.close()

    _, sync_msg = await sync_vaga_status(
        org_dir,
        vaga_id,
        "INSCRITO",
        nota,
        dry_run=False,
    )
    return (vaga_id, sync_msg)
