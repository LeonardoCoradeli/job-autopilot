"""Parser e classificador determinístico de e-mails de recrutamento (100% stdlib)."""

from __future__ import annotations

import email.message
import html
import re
import unicodedata
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from email.header import decode_header
from typing import Any


@dataclass
class EmailMessageSummary:
    """Resumo normalizado de uma mensagem IMAP para triagem."""

    message_id: str
    uid: str
    folder: str
    sender: str
    subject: str
    date_iso: str
    body_text: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ClassificationResult:
    """Resultado determinístico da classificação de um e-mail."""

    kind: str  # "STATUS_UPDATE" | "ACTION_REQUIRED" | "JOB_ALERT" | "IGNORE"
    matched_vaga_id: int | None
    matched_empresa: str
    suggested_status: str | None
    summary: str
    priority: str = "normal"
    matched_keywords: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


_PLATFORM_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("gupy", re.compile(r"(?<![a-z0-9])gupy(?:\.io)?(?![a-z0-9])")),
    ("mindsight", re.compile(r"(?<![a-z0-9])mindsight(?:\.com\.br)?(?![a-z0-9])")),
    ("greenhouse", re.compile(r"(?<![a-z0-9])greenhouse(?:\.io)?(?![a-z0-9])")),
    ("lever", re.compile(r"(?<![a-z0-9])lever(?:\.co)?(?![a-z0-9])")),
    ("solides", re.compile(r"(?<![a-z0-9])solides(?:\.com\.br)?(?![a-z0-9])")),
    ("kenoby", re.compile(r"(?<![a-z0-9])kenoby(?:\.com)?(?![a-z0-9])")),
    ("workable", re.compile(r"(?<![a-z0-9])workable(?:\.com)?(?![a-z0-9])")),
    ("ashby", re.compile(r"(?<![a-z0-9])ashby(?:hq)?(?:\.com)?(?![a-z0-9])")),
    ("linkedin", re.compile(r"(?<![a-z0-9])linkedin(?:\.com)?(?![a-z0-9])")),
    ("programathor", re.compile(r"(?<![a-z0-9])programathor(?:\.com\.br)?(?![a-z0-9])")),
    ("catho", re.compile(r"(?<![a-z0-9])catho(?:\.com\.br)?(?![a-z0-9])")),
    ("infojobs", re.compile(r"(?<![a-z0-9])infojobs(?:\.com\.br)?(?![a-z0-9])")),
    ("indeed", re.compile(r"(?<![a-z0-9])indeed(?:\.com(?:\.br)?)?(?![a-z0-9])")),
    ("pandape", re.compile(r"(?<![a-z0-9])pandape(?:\.com\.br)?(?![a-z0-9])")),
    ("vagas.com", re.compile(r"(?<![a-z0-9])vagas\.com(?:\.br)?(?![a-z0-9])")),
)

_RECRUITMENT_TERMS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(pattern)
    for pattern in (
        r"(?<![a-z0-9])processo seletivo(?![a-z0-9])",
        r"(?<![a-z0-9])candidatura(?![a-z0-9])",
        r"(?<![a-z0-9])recrutamento(?![a-z0-9])",
        r"(?<![a-z0-9])selecao(?![a-z0-9])",
        r"(?<![a-z0-9])talent acquisition(?![a-z0-9])",
        r"(?<![a-z0-9])recursos humanos(?![a-z0-9])",
        r"(?<![a-z0-9])rh(?![a-z0-9])",
        r"(?<![a-z0-9])vagas?(?![a-z0-9])",
        r"(?<![a-z0-9])entrevista(?![a-z0-9])",
        r"(?<![a-z0-9])interview(?![a-z0-9])",
        r"(?<![a-z0-9])curriculo(?![a-z0-9])",
        r"(?<![a-z0-9])carta[- ]oferta(?![a-z0-9])",
        r"(?<![a-z0-9])proposta de (?:emprego|trabalho|contratacao)(?![a-z0-9])",
        r"(?<![a-z0-9])desafio tecnico(?![a-z0-9])",
        r"(?<![a-z0-9])teste tecnico(?![a-z0-9])",
        r"(?<![a-z0-9])teste comportamental(?![a-z0-9])",
        r"(?<![a-z0-9])fit cultural(?![a-z0-9])",
        r"(?<![a-z0-9])admissao(?![a-z0-9])",
        r"(?<![a-z0-9])triagem(?![a-z0-9])",
        r"(?<![a-z0-9])alerta de vagas(?![a-z0-9])",
        r"(?<![a-z0-9])bater um papo(?![a-z0-9])",
        r"(?<![a-z0-9])vamos conversar(?![a-z0-9])",
        r"(?<![a-z0-9])alinhamento(?![a-z0-9])",
        r"(?<![a-z0-9])retorno sobre(?![a-z0-9])",
        r"(?<![a-z0-9])gostamos do seu perfil(?![a-z0-9])",
        r"(?<![a-z0-9])recebemos seu curriculo(?![a-z0-9])",
        r"(?<![a-z0-9])oportunidade(?![a-z0-9])",
    )
)

_IGNORED_COMPANY_NAMES = {
    "empresa nao informada",
    "nao informada",
    "nao informado",
    "desconhecida",
    "n/a",
    "na",
}

_CORPORATE_SUFFIX_RE = re.compile(
    r"(?:\s+(?:ltda|s/?a|s\.a\.|eireli|me|epp|inc|corp|llc|tecnologia|brasil))+$"
)

_STATUS_PRIORITY = {
    "PROPOSTA": 5,
    "ENTREVISTA": 4,
    "EM_ANALISE": 3,
    "INSCRITO": 2,
    "OPORTUNIDADE": 1,
}

# Padrões de classificação (textos já normalizados sem acento e em minúsculas)
_REJECTION_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("nao seguiremos", re.compile(r"(?<![a-z0-9])nao seguiremos(?![a-z0-9])")),
    ("outros candidatos", re.compile(r"(?<![a-z0-9])outros candidatos(?![a-z0-9])")),
    ("infelizmente", re.compile(r"(?<![a-z0-9])infelizmente(?![a-z0-9])")),
    ("nao avancou", re.compile(r"(?<![a-z0-9])nao avancou(?![a-z0-9])")),
    ("nao foi selecionado", re.compile(r"(?<![a-z0-9])nao foi selecionad[oa](?![a-z0-9])")),
    ("seguimos com outro", re.compile(r"(?<![a-z0-9])seguimos com outr[oa](?![a-z0-9])")),
    ("nao foi dessa vez", re.compile(r"(?<![a-z0-9])nao foi dessa vez(?![a-z0-9])")),
    ("nao daremos continuidade", re.compile(r"(?<![a-z0-9])nao daremos continuidade(?![a-z0-9])")),
    ("nao foi possivel seguir", re.compile(r"(?<![a-z0-9])nao foi possivel seguir(?![a-z0-9])")),
    ("candidatura nao selecionada", re.compile(r"(?<![a-z0-9])candidatura nao selecionada(?![a-z0-9])")),
    ("not moving forward", re.compile(r"(?<![a-z0-9])not moving forward(?![a-z0-9])")),
    ("other candidates", re.compile(r"(?<![a-z0-9])other candidates(?![a-z0-9])")),
    ("not selected", re.compile(r"(?<![a-z0-9])not selected(?![a-z0-9])")),
)

_CLOSED_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("vaga encerrada", re.compile(r"(?<![a-z0-9])vaga encerrada(?![a-z0-9])")),
    ("vaga cancelada", re.compile(r"(?<![a-z0-9])vaga cancelada(?![a-z0-9])")),
    ("vaga congelada", re.compile(r"(?<![a-z0-9])vaga congelada(?![a-z0-9])")),
    ("posicao suspensa", re.compile(r"(?<![a-z0-9])posicao suspensa(?![a-z0-9])")),
    ("posicao encerrada", re.compile(r"(?<![a-z0-9])posicao encerrada(?![a-z0-9])")),
    ("posicao cancelada", re.compile(r"(?<![a-z0-9])posicao cancelada(?![a-z0-9])")),
    ("processo encerrado", re.compile(r"(?<![a-z0-9])processo(?: seletivo)? encerrado(?![a-z0-9])")),
    ("vaga pausada", re.compile(r"(?<![a-z0-9])vaga pausada(?![a-z0-9])")),
    ("position closed", re.compile(r"(?<![a-z0-9])position (?:closed|cancelled|canceled|filled)(?![a-z0-9])")),
)

_ACTION_INVITE_PATTERNS: tuple[tuple[str, re.Pattern[str], str], ...] = (
    ("convite para entrevista", re.compile(r"(?<![a-z0-9])convite(?: para)? entrevista(?![a-z0-9])"), "ENTREVISTA"),
    ("agendar entrevista", re.compile(r"(?<![a-z0-9])agendar(?: sua)? entrevista(?![a-z0-9])"), "ENTREVISTA"),
    ("agendamento de entrevista", re.compile(r"(?<![a-z0-9])agendamento de entrevista(?![a-z0-9])"), "ENTREVISTA"),
    ("marcar entrevista", re.compile(r"(?<![a-z0-9])marcar(?: uma)? entrevista(?![a-z0-9])"), "ENTREVISTA"),
    ("entrevista agendada", re.compile(r"(?<![a-z0-9])entrevista agendada(?![a-z0-9])"), "ENTREVISTA"),
    ("confirmar entrevista", re.compile(r"(?<![a-z0-9])confirmar(?: sua)? entrevista(?![a-z0-9])"), "ENTREVISTA"),
    ("disponibilidade para entrevista", re.compile(r"(?<![a-z0-9])disponibilidade para entrevista(?![a-z0-9])"), "ENTREVISTA"),
    ("horarios para entrevista", re.compile(r"(?<![a-z0-9])horarios para(?: uma| a)? entrevista(?![a-z0-9])"), "ENTREVISTA"),
    ("link da entrevista", re.compile(r"(?<![a-z0-9])link da entrevista(?![a-z0-9])"), "ENTREVISTA"),
    ("interview invitation", re.compile(r"(?<![a-z0-9])interview invitation(?![a-z0-9])"), "ENTREVISTA"),
    ("schedule an interview", re.compile(r"(?<![a-z0-9])schedule (?:an|your) interview(?![a-z0-9])"), "ENTREVISTA"),
    ("bater um papo", re.compile(r"(?<![a-z0-9])bater um papo(?![a-z0-9])"), "ENTREVISTA"),
    ("vamos conversar", re.compile(r"(?<![a-z0-9])vamos conversar(?![a-z0-9])"), "ENTREVISTA"),
    ("envio de documentos", re.compile(r"(?<![a-z0-9])envio de documentos(?![a-z0-9])"), "PROPOSTA"),
    ("enviar documentos", re.compile(r"(?<![a-z0-9])enviar(?: os| seus)? documentos(?![a-z0-9])"), "PROPOSTA"),
    ("documentacao admissional", re.compile(r"(?<![a-z0-9])documentacao admissional(?![a-z0-9])"), "PROPOSTA"),
    ("documentos para admissao", re.compile(r"(?<![a-z0-9])documentos para admissao(?![a-z0-9])"), "PROPOSTA"),
    ("exame admissional", re.compile(r"(?<![a-z0-9])exame admissional(?![a-z0-9])"), "PROPOSTA"),
    ("admissao", re.compile(r"(?<![a-z0-9])(?:processo de |para |etapa de )admissao(?![a-z0-9])"), "PROPOSTA"),
    ("link do teste", re.compile(r"(?<![a-z0-9])link (?:do|para o) teste(?![a-z0-9])"), "EM_ANALISE"),
    ("realize o teste", re.compile(r"(?<![a-z0-9])(?:realize|faca|responda|conclua|complete) o teste(?![a-z0-9])"), "EM_ANALISE"),
    ("prazo do teste", re.compile(r"(?<![a-z0-9])prazo (?:do teste|para realizar|para concluir|ate)(?![a-z0-9])"), "EM_ANALISE"),
    ("mindsight", re.compile(r"(?<![a-z0-9])mindsight(?![a-z0-9])"), "EM_ANALISE"),
)

_ACTION_TEST_PATTERNS: tuple[tuple[str, re.Pattern[str], str], ...] = (
    ("teste comportamental", re.compile(r"(?<![a-z0-9])teste comportamental(?![a-z0-9])"), "EM_ANALISE"),
    ("teste tecnico", re.compile(r"(?<![a-z0-9])teste tecnico(?![a-z0-9])"), "EM_ANALISE"),
    ("desafio tecnico", re.compile(r"(?<![a-z0-9])desafio tecnico(?![a-z0-9])"), "EM_ANALISE"),
    ("avaliacao tecnica", re.compile(r"(?<![a-z0-9])avaliacao tecnica(?![a-z0-9])"), "EM_ANALISE"),
    ("fit cultural", re.compile(r"(?<![a-z0-9])(?:teste|questionario|etapa) de fit cultural(?![a-z0-9])"), "EM_ANALISE"),
    ("gupy teste", re.compile(r"(?<![a-z0-9])gupy.{0,40}(?:teste|etapa|avaliacao|prazo|fit cultural)|(?:teste|avaliacao|fit cultural).{0,40}gupy(?![a-z0-9])"), "EM_ANALISE"),
    ("coding challenge", re.compile(r"(?<![a-z0-9])(?:technical|coding) challenge(?![a-z0-9])"), "EM_ANALISE"),
)

_OFFER_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("carta oferta", re.compile(r"(?<![a-z0-9])carta[- ]oferta(?![a-z0-9])")),
    ("aprovado na etapa final", re.compile(r"(?<![a-z0-9])aprovado na etapa final(?![a-z0-9])")),
    ("efetivacao", re.compile(r"(?<![a-z0-9])efetivacao(?![a-z0-9])")),
    ("proposta salarial", re.compile(r"(?<![a-z0-9])proposta salarial(?![a-z0-9])")),
    ("proposta de trabalho", re.compile(r"(?<![a-z0-9])proposta de (?:trabalho|emprego|contratacao)(?![a-z0-9])")),
    ("job offer", re.compile(r"(?<![a-z0-9])(?:job offer|offer letter)(?![a-z0-9])")),
    ("proposta", re.compile(r"(?<![a-z0-9])proposta(?![a-z0-9])")),
)

_INTERVIEW_STATUS_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("etapa de entrevista", re.compile(r"(?<![a-z0-9])etapa de entrevista(?![a-z0-9])")),
    ("proxima etapa entrevista", re.compile(r"(?<![a-z0-9])proxima etapa[: ]+entrevista(?![a-z0-9])")),
    ("entrevista confirmada", re.compile(r"(?<![a-z0-9])entrevista confirmada(?![a-z0-9])")),
    ("selecionado para entrevista", re.compile(r"(?<![a-z0-9])selecionad[oa] para(?: a)? entrevista(?![a-z0-9])")),
)

_ANALYSIS_STATUS_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("em analise", re.compile(r"(?<![a-z0-9])em analise(?![a-z0-9])")),
    ("em triagem", re.compile(r"(?<![a-z0-9])em triagem(?![a-z0-9])")),
    ("curriculo visualizado", re.compile(r"(?<![a-z0-9])curriculo visualizado(?![a-z0-9])")),
    ("candidatura visualizada", re.compile(r"(?<![a-z0-9])candidatura visualizada(?![a-z0-9])")),
    ("avancou para a proxima etapa", re.compile(r"(?<![a-z0-9])avancou para (?:a )?proxima (?:etapa|fase)(?![a-z0-9])")),
    ("avanco de fase", re.compile(r"(?<![a-z0-9])avanco de (?:fase|etapa)(?![a-z0-9])")),
    ("proxima etapa", re.compile(r"(?<![a-z0-9])proxima (?:etapa|fase)(?![a-z0-9])")),
    ("seguimos com sua candidatura", re.compile(r"(?<![a-z0-9])seguimos com sua candidatura(?![a-z0-9])")),
    ("recebemos sua candidatura", re.compile(r"(?<![a-z0-9])recebemos sua candidatura(?![a-z0-9])")),
    ("candidatura recebida", re.compile(r"(?<![a-z0-9])candidatura recebida(?![a-z0-9])")),
    ("under review", re.compile(r"(?<![a-z0-9])under review(?![a-z0-9])")),
    ("gostamos do seu perfil", re.compile(r"(?<![a-z0-9])gostamos do seu perfil(?![a-z0-9])")),
    ("retorno sobre", re.compile(r"(?<![a-z0-9])retorno sobre(?![a-z0-9])")),
    ("recebemos seu curriculo", re.compile(r"(?<![a-z0-9])recebemos seu curriculo(?![a-z0-9])")),
)

_JOB_ALERT_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("vagas para voce", re.compile(r"(?<![a-z0-9])vagas para voce(?![a-z0-9])")),
    ("nova vaga", re.compile(r"(?<![a-z0-9])novas? vagas?(?![a-z0-9])")),
    ("alerta de vagas", re.compile(r"(?<![a-z0-9])alertas? de vagas(?![a-z0-9])")),
    ("oportunidades recomendadas", re.compile(r"(?<![a-z0-9])oportunidades recomendadas(?![a-z0-9])")),
    ("vagas recomendadas", re.compile(r"(?<![a-z0-9])vagas recomendadas(?![a-z0-9])")),
    ("vagas semelhantes", re.compile(r"(?<![a-z0-9])vagas semelhantes(?![a-z0-9])")),
    ("newsletter de vagas", re.compile(r"(?<![a-z0-9])newsletter de vagas(?![a-z0-9])")),
    ("job alert", re.compile(r"(?<![a-z0-9])job alerts?(?![a-z0-9])")),
    ("jobs for you", re.compile(r"(?<![a-z0-9])jobs for you(?![a-z0-9])")),
    ("recommended jobs", re.compile(r"(?<![a-z0-9])recommended jobs(?![a-z0-9])")),
    ("new jobs", re.compile(r"(?<![a-z0-9])new jobs(?![a-z0-9])")),
)


def _normalize_text(value: str | None) -> str:
    """Remove acentos, converte para minúsculas e normaliza espaços."""
    if not value:
        return ""
    decomposed = unicodedata.normalize("NFKD", value)
    without_accents = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    return " ".join(without_accents.lower().split())


def decode_mime_header(value: str | None) -> str:
    """Decodifica cabeçalhos MIME (UTF-8, ISO-8859-1, etc.) em string limpa."""
    if not value:
        return ""
    decoded_parts: list[str] = []
    for chunk, charset in decode_header(value):
        if isinstance(chunk, bytes):
            decoded = None
            for enc in (charset, "utf-8", "latin-1"):
                if not enc:
                    continue
                try:
                    decoded = chunk.decode(enc, errors="strict")
                    break
                except (LookupError, UnicodeDecodeError):
                    continue
            if decoded is None:
                decoded = chunk.decode("utf-8", errors="replace")
            decoded_parts.append(decoded)
        else:
            decoded_parts.append(str(chunk))
    return " ".join("".join(decoded_parts).split())


def _clean_html(raw_html: str) -> str:
    """Remove scripts, estilos e tags HTML preservando quebras de linha lógicas."""
    cleaned = re.sub(r"(?is)<(script|style|head)[^>]*>.*?</\1>", " ", raw_html)
    cleaned = re.sub(r"(?s)<!--.*?-->", " ", cleaned)
    cleaned = re.sub(r"(?i)<br\s*/?>|</(?:p|div|li|tr|h[1-6])>", "\n", cleaned)
    cleaned = re.sub(r"<[^>]+>", " ", cleaned)
    return html.unescape(cleaned)


def _decode_part_payload(part: email.message.Message) -> str:
    payload = part.get_payload(decode=True)
    if not payload:
        return ""
    charset = part.get_content_charset() or "utf-8"
    for enc in (charset, "utf-8", "latin-1"):
        try:
            return payload.decode(enc, errors="strict")
        except (LookupError, UnicodeDecodeError):
            continue
    return payload.decode("utf-8", errors="replace")


def extract_email_body(msg: email.message.Message, max_chars: int = 4000) -> str:
    """Extrai o corpo do e-mail priorizando text/plain com fallback limpo para text/html."""
    if max_chars <= 0:
        return ""

    plain_parts: list[str] = []
    html_parts: list[str] = []

    if msg.is_multipart():
        for part in msg.walk():
            if part.is_multipart():
                continue
            disposition = str(part.get("Content-Disposition") or "").lower()
            if "attachment" in disposition:
                continue
            ctype = part.get_content_type()
            if ctype == "text/plain":
                text = _decode_part_payload(part)
                if text.strip():
                    plain_parts.append(text)
            elif ctype == "text/html":
                text = _decode_part_payload(part)
                if text.strip():
                    html_parts.append(text)
    else:
        ctype = msg.get_content_type()
        text = _decode_part_payload(msg)
        if text.strip():
            if ctype == "text/html":
                html_parts.append(text)
            else:
                plain_parts.append(text)

    if plain_parts:
        raw_text = "\n".join(plain_parts)
    elif html_parts:
        raw_text = _clean_html("\n".join(html_parts))
    else:
        return ""

    lines = [" ".join(line.split()) for line in raw_text.splitlines()]
    normalized = "\n".join(line for line in lines if line)
    if len(normalized) > max_chars:
        return normalized[:max_chars].rstrip()
    return normalized


def _company_variants(company: str) -> list[str]:
    """Gera variantes seguras (>= 3 chars) para casamento de nome de empresa."""
    base = _normalize_text(company)
    if len(base) < 3 or base in _IGNORED_COMPANY_NAMES:
        return []

    variants = [base]
    stripped = _CORPORATE_SUFFIX_RE.sub("", base).strip()
    if len(stripped) >= 3 and stripped != base and stripped not in _IGNORED_COMPANY_NAMES:
        variants.append(stripped)
    return variants


def _match_company_in_fields(
    company: str,
    sender_norm: str,
    subject_norm: str,
    body_norm: str,
    sender_compact: str,
) -> int:
    """Retorna pontuação > 0 se empresa casar com segurança, ou 0 caso contrário."""
    variants = _company_variants(company)
    if not variants:
        return 0

    best_score = 0
    for variant in variants:
        pattern = re.compile(rf"(?<![a-z0-9]){re.escape(variant)}(?![a-z0-9])")
        score = 0
        if pattern.search(sender_norm):
            score += 5
        else:
            compact_variant = re.sub(r"[^a-z0-9]", "", variant)
            if len(compact_variant) >= 4 and compact_variant in sender_compact:
                score += 4
        if pattern.search(subject_norm):
            score += 4
        if pattern.search(body_norm):
            score += 2
        best_score = max(best_score, score)
    return best_score


def is_recruitment_candidate(
    sender: str,
    subject: str,
    body: str = "",
    tracked_companies: Sequence[str] = (),
) -> bool:
    """Identifica se o e-mail é candidato à triagem de vagas/recrutamento."""
    sender_norm = _normalize_text(sender)
    subject_norm = _normalize_text(subject)
    body_norm = _normalize_text(body)
    combined = f"{sender_norm}\n{subject_norm}\n{body_norm}".strip()
    if not combined:
        return False

    for _, pattern in _PLATFORM_PATTERNS:
        if pattern.search(combined):
            return True

    for pattern in _RECRUITMENT_TERMS:
        if pattern.search(combined):
            return True

    sender_compact = re.sub(r"[^a-z0-9]", "", sender_norm)
    for company in tracked_companies:
        if _match_company_in_fields(
            company, sender_norm, subject_norm, body_norm, sender_compact
        ) > 0:
            return True

    return False


def match_vaga(
    sender: str,
    subject: str,
    body: str,
    active_vagas: Sequence[dict[str, Any]],
) -> dict[str, Any] | None:
    """Casa uma vaga ativa com remetente/assunto/corpo evitando falsos positivos (< 3 chars)."""
    if not active_vagas:
        return None

    sender_norm = _normalize_text(sender)
    subject_norm = _normalize_text(subject)
    body_norm = _normalize_text(body)
    sender_compact = re.sub(r"[^a-z0-9]", "", sender_norm)
    text_norm = f"{subject_norm}\n{body_norm}"

    best_vaga: dict[str, Any] | None = None
    best_rank: tuple[int, int, int, int] = (0, 0, 0, 0)

    for vaga in active_vagas:
        empresa = str(vaga.get("empresa") or "").strip()
        company_score = _match_company_in_fields(
            empresa, sender_norm, subject_norm, body_norm, sender_compact
        )
        if company_score <= 0:
            continue

        title_bonus = 0
        titulo_norm = _normalize_text(str(vaga.get("titulo") or ""))
        if titulo_norm:
            title_tokens = [tok for tok in re.findall(r"[a-z0-9]{4,}", titulo_norm)]
            if title_tokens and any(
                re.search(rf"(?<![a-z0-9]){re.escape(tok)}(?![a-z0-9])", text_norm)
                for tok in title_tokens
            ):
                title_bonus = 1

        status_rank = _STATUS_PRIORITY.get(str(vaga.get("status") or "").upper(), 0)
        empresa_len = len(_normalize_text(empresa))
        rank = (company_score + title_bonus, status_rank, empresa_len, int(vaga.get("id") or 0))
        if rank > best_rank:
            best_rank = rank
            best_vaga = vaga

    return best_vaga


def _collect_matches(
    patterns: Sequence[tuple[str, re.Pattern[str]]],
    text: str,
) -> list[str]:
    hits: list[str] = []
    for label, pattern in patterns:
        if pattern.search(text) and label not in hits:
            hits.append(label)
    return hits


def classify_email(
    msg: EmailMessageSummary,
    active_vagas: Sequence[dict[str, Any]] = (),
) -> ClassificationResult:
    """Classifica um e-mail seguindo prioridades determinísticas da Fase 2."""
    matched_vaga = match_vaga(msg.sender, msg.subject, msg.body_text, active_vagas)
    matched_vaga_id = (
        int(matched_vaga["id"])
        if matched_vaga is not None and matched_vaga.get("id") is not None
        else None
    )
    matched_empresa = str(matched_vaga.get("empresa") or "") if matched_vaga else ""

    sender_norm = _normalize_text(msg.sender)
    subject_norm = _normalize_text(msg.subject)
    body_norm = _normalize_text(msg.body_text)
    content_norm = f"{subject_norm}\n{body_norm}".strip()
    empresa_label = f" ({matched_empresa})" if matched_empresa else ""

    rejection_hits = _collect_matches(_REJECTION_PATTERNS, content_norm)
    closed_hits = _collect_matches(_CLOSED_PATTERNS, content_norm)

    # Prioridade 1: ACTION_REQUIRED (convites, prazos/links de testes, admissão/documentos)
    invite_hits: list[str] = []
    invite_status: str | None = None
    for label, pattern, status in _ACTION_INVITE_PATTERNS:
        if pattern.search(content_norm):
            invite_hits.append(label)
            if invite_status is None:
                invite_status = status

    if invite_hits and not ((rejection_hits or closed_hits) and invite_hits == ["mindsight"]):
        return ClassificationResult(
            kind="ACTION_REQUIRED",
            matched_vaga_id=matched_vaga_id,
            matched_empresa=matched_empresa,
            suggested_status=invite_status,
            summary=f"Ação necessária{empresa_label}: {msg.subject}",
            priority="high",
            matched_keywords=invite_hits,
        )

    test_hits: list[str] = []
    test_status: str | None = None
    for label, pattern, status in _ACTION_TEST_PATTERNS:
        if pattern.search(content_norm):
            test_hits.append(label)
            if test_status is None:
                test_status = status

    if test_hits and not (rejection_hits or closed_hits):
        return ClassificationResult(
            kind="ACTION_REQUIRED",
            matched_vaga_id=matched_vaga_id,
            matched_empresa=matched_empresa,
            suggested_status=test_status,
            summary=f"Ação necessária{empresa_label}: {msg.subject}",
            priority="high",
            matched_keywords=test_hits,
        )

    # Prioridade 2: STATUS_UPDATE
    if rejection_hits:
        return ClassificationResult(
            kind="STATUS_UPDATE",
            matched_vaga_id=matched_vaga_id,
            matched_empresa=matched_empresa,
            suggested_status="REJEITADO",
            summary=f"Atualização (REJEITADO){empresa_label}: {msg.subject}",
            priority="normal",
            matched_keywords=rejection_hits,
        )

    if closed_hits:
        return ClassificationResult(
            kind="STATUS_UPDATE",
            matched_vaga_id=matched_vaga_id,
            matched_empresa=matched_empresa,
            suggested_status="ENCERRADA",
            summary=f"Atualização (ENCERRADA){empresa_label}: {msg.subject}",
            priority="normal",
            matched_keywords=closed_hits,
        )

    # Verifica alertas antes de matches amplos de proposta/análise para evitar falso positivo em newsletters
    alert_hits = _collect_matches(_JOB_ALERT_PATTERNS, content_norm)
    is_alert_sender = any(
        tok in sender_norm for tok in ("jobalerts", "jobs-noreply", "alertas@", "newsletter")
    )

    offer_hits = _collect_matches(_OFFER_PATTERNS, content_norm)
    if offer_hits and not (alert_hits and offer_hits == ["proposta"]):
        # Evita falso positivo em "proposta comercial" / "proposta de valor" sem contexto de vaga
        is_generic_proposal = (
            offer_hits == ["proposta"]
            and matched_vaga is None
            and not is_recruitment_candidate(msg.sender, msg.subject, msg.body_text)
        )
        if not is_generic_proposal:
            return ClassificationResult(
                kind="STATUS_UPDATE",
                matched_vaga_id=matched_vaga_id,
                matched_empresa=matched_empresa,
                suggested_status="PROPOSTA",
                summary=f"Atualização (PROPOSTA){empresa_label}: {msg.subject}",
                priority="normal",
                matched_keywords=offer_hits,
            )

    interview_status_hits = _collect_matches(_INTERVIEW_STATUS_PATTERNS, content_norm)
    if interview_status_hits:
        return ClassificationResult(
            kind="STATUS_UPDATE",
            matched_vaga_id=matched_vaga_id,
            matched_empresa=matched_empresa,
            suggested_status="ENTREVISTA",
            summary=f"Atualização (ENTREVISTA){empresa_label}: {msg.subject}",
            priority="normal",
            matched_keywords=interview_status_hits,
        )

    analysis_hits = _collect_matches(_ANALYSIS_STATUS_PATTERNS, content_norm)
    if analysis_hits:
        return ClassificationResult(
            kind="STATUS_UPDATE",
            matched_vaga_id=matched_vaga_id,
            matched_empresa=matched_empresa,
            suggested_status="EM_ANALISE",
            summary=f"Atualização (EM_ANALISE){empresa_label}: {msg.subject}",
            priority="normal",
            matched_keywords=analysis_hits,
        )

    # Prioridade 3: JOB_ALERT (nunca sugere cadastro automático)
    if alert_hits or (is_alert_sender and is_recruitment_candidate(msg.sender, msg.subject, msg.body_text)):
        keywords = alert_hits if alert_hits else ["job alert sender"]
        return ClassificationResult(
            kind="JOB_ALERT",
            matched_vaga_id=None,
            matched_empresa="",
            suggested_status=None,
            summary=f"Alerta de vagas (sem cadastro automático): {msg.subject}",
            priority="low",
            matched_keywords=keywords,
        )

    if matched_vaga is not None:
        return ClassificationResult(
            kind="STATUS_UPDATE",
            matched_vaga_id=matched_vaga_id,
            matched_empresa=matched_empresa,
            suggested_status="EM_ANALISE",
            summary=f"Atualização (EM_ANALISE){empresa_label}: {msg.subject}",
            priority="normal",
            matched_keywords=["matched_vaga"],
        )

    return ClassificationResult(
        kind="IGNORE",
        matched_vaga_id=matched_vaga_id,
        matched_empresa=matched_empresa,
        suggested_status=None,
        summary=f"Ignorado: {msg.subject}",
        priority="normal",
        matched_keywords=[],
    )
