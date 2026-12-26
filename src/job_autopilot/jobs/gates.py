"""Gates determinísticos e seleção/preparação de currículo para candidaturas."""

from __future__ import annotations

import re
import shutil
import subprocess
import unicodedata
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path


@dataclass
class GateEvaluation:
    """Resultado da avaliação determinística de elegibilidade de uma vaga."""

    passed: bool
    location_status: str
    language_status: str
    cnh_status: str
    stack_alerts: list[str]
    blocking_reasons: list[str]


_NEGATED_REMOTE_RE = re.compile(
    r"\b(?:nao|sem)\s+(?:e\s+|eh\s+|sera\s+)?(?:100%\s*)?"
    r"(?:remoto|remote|home\s*-?\s*office|trabalho\s+remoto)\b"
)
_REMOTE_RE = re.compile(
    r"\b(?:remoto|remote|home\s*-?\s*office|anywhere|trabalho\s+remoto)\b"
)
_LOCAL_CITY_RE = re.compile(r"\b(?:presidente\s+prudente|osvaldo\s+cruz)\b")
_PERIODIC_HYBRID_RE = re.compile(
    r"\b(?:quinzenal|mensal|trimestral|1x\s+(?:por|ao)\s+mes|uma\s+vez\s+(?:por|ao)\s+mes)\b"
)
_PRESENCIAL_RE = re.compile(r"\b(?:presencial|on\s*-?\s*site|onsite)\b")
_HYBRID_RE = re.compile(r"\b(?:hibrido|hibrida|hybrid)\b")
_WEEKLY_RE = re.compile(
    r"\b(?:semanal|\d+\s*x\s*(?:por|ao|na)\s*semana|"
    r"\d+\s*(?:vezes|dias)\s*(?:por|na|a)\s*semana|toda\s+semana)\b"
)

_SPOKEN_ENGLISH_RE = re.compile(
    r"\b(?:entrevistas?\s+em\s+ingles|conversacao\s+em\s+ingles|ingles\s+fluente|"
    r"fluent\s+english|english\s+interviews?|dail(?:y|ies)\s+em\s+ingles|"
    r"english\s+required\s+for\s+calls|advanced\s+spoken\s+english)\b"
)

_ENGLISH_JOB_MARKERS_RE: tuple[re.Pattern[str], ...] = tuple(
    re.compile(rf"\b{re.escape(term)}\b")
    for term in (
        "we are",
        "you will",
        "requirements",
        "responsibilities",
        "experience with",
        "looking for",
        "apply",
        "salary",
        "benefits",
        "engineer",
        "developer",
        "remote",
    )
)

_PORTUGUESE_JOB_MARKERS_RE: tuple[re.Pattern[str], ...] = tuple(
    re.compile(rf"\b{re.escape(term)}\b")
    for term in (
        "vaga",
        "requisitos",
        "experiencia",
        "beneficios",
        "candidatar",
        "desenvolvedor",
        "remoto",
        "trabalho",
        "conhecimento",
        "atuar",
        "empresa",
        "salario",
    )
)

_SENIOR_TITLE_RE = re.compile(
    r"\b(?:senior|sr\.?|staff|principal|tech\s+lead|founding\s+engineer|"
    r"especialista|coordenador|gerente)\b"
)
_NON_SENIOR_TITLE_RE = re.compile(
    r"\b(?:junior|jr\.?|pleno|mid|estagio|trainee)\b"
)

_MOTO_CNH_RE = re.compile(
    r"\b(?:moto\s+propria|entregador\s+(?:de\s+)?moto|"
    r"cnh\s+(?:categoria\s+)?a(?![\s/]*b|\s+ou\s+b)\b|"
    r"habilitacao\s+(?:para\s+)?moto|motocicleta|motoboy)\b"
)

_STACK_ALERT_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("angular", re.compile(r"\bangular(?:js)?\b")),
    ("sap", re.compile(r"\bsap\b")),
    ("servicenow", re.compile(r"\bservicenow\b")),
)
_REACT_RE = re.compile(r"\breact\b")

_CSHARP_STRONG_RE = re.compile(
    r"(?:(?<!\w)c#(?!\w)|(?<!\w)\.net\b|\bcsharp\b|\bdotnet\b|\basp\.net\b|"
    r"\boracle\b|\bpl/?sql\b|\bsustentacao\b)"
)
_SQL_RE = re.compile(r"\bsql\b")
_PYTHON_AI_RE = re.compile(
    r"\b(?:python|ia|inteligencia\s+artificial|ai|llm|llms|dados|"
    r"data\s+science|machine\s+learning)\b"
)
_SUPPORT_RE = re.compile(
    r"\b(?:suporte|atendimento|help\s*-?\s*desk|service\s*-?\s*desk)\b"
)

_EXCLUDED_CV_SUBSTRINGS = ("producao_operacional", "loja_vendas")


def _normalize(text: str) -> str:
    """Remove acentos, converte para minúsculas e normaliza espaços."""
    nfkd = unicodedata.normalize("NFKD", text or "")
    ascii_only = nfkd.encode("ascii", "ignore").decode("ascii").lower()
    return re.sub(r"\s+", " ", ascii_only).strip()


def evaluate_gates(
    title: str,
    body: str,
    location: str = "",
    labels: Sequence[str] = (),
) -> GateEvaluation:
    """Avalia os gates determinísticos de localização, idioma, CNH e stack."""
    title_norm = _normalize(title)
    body_norm = _normalize(body)
    location_norm = _normalize(location)
    labels_norm = _normalize(" ".join(labels))
    full_text = " ".join(
        part for part in (title_norm, location_norm, labels_norm, body_norm) if part
    )

    blocking_reasons: list[str] = []

    # 1. Location Gate
    remote_candidate_text = _NEGATED_REMOTE_RE.sub(" ", full_text)
    is_remote = bool(_REMOTE_RE.search(remote_candidate_text))
    is_local = bool(_LOCAL_CITY_RE.search(full_text))
    is_periodic_hybrid = bool(_PERIODIC_HYBRID_RE.search(full_text))
    is_presencial = bool(_PRESENCIAL_RE.search(full_text))
    is_weekly_hybrid = bool(_HYBRID_RE.search(full_text) and _WEEKLY_RE.search(full_text))

    if is_remote or is_local or is_periodic_hybrid:
        location_status = "PASS"
    elif is_presencial or is_weekly_hybrid:
        location_status = "FAIL"
        blocking_reasons.append(
            "Localização incompatível: presencial ou híbrido semanal fora de "
            "Presidente Prudente / Osvaldo Cruz."
        )
    else:
        location_status = "WARN"

    # 2. Language Gate
    spoken_english = bool(_SPOKEN_ENGLISH_RE.search(full_text))
    english_hits = sum(
        1 for pattern in _ENGLISH_JOB_MARKERS_RE if pattern.search(full_text)
    )
    portuguese_hits = sum(
        1 for pattern in _PORTUGUESE_JOB_MARKERS_RE if pattern.search(full_text)
    )
    all_english_post = english_hits >= 4 and portuguese_hits == 0

    if spoken_english or all_english_post:
        language_status = "FAIL"
        if spoken_english:
            blocking_reasons.append(
                "Idioma incompatível: vaga exige inglês falado ou conversação ao vivo."
            )
        if all_english_post:
            blocking_reasons.append(
                "Idioma incompatível: anúncio internacional 100% em inglês."
            )
    else:
        language_status = "PASS"

    # 3. CNH Gate
    if _MOTO_CNH_RE.search(full_text):
        cnh_status = "FAIL"
        blocking_reasons.append(
            "CNH incompatível: vaga exige motocicleta ou habilitação categoria A prática."
        )
    else:
        cnh_status = "PASS"

    # 4. Stack Vetos
    stack_alerts = [
        name for name, pattern in _STACK_ALERT_PATTERNS if pattern.search(full_text)
    ]

    if _STACK_ALERT_PATTERNS[0][1].search(title_norm) and not _REACT_RE.search(title_norm):
        blocking_reasons.append("Stack vetada no título: Angular sem React.")
    if _STACK_ALERT_PATTERNS[1][1].search(title_norm):
        blocking_reasons.append("Stack vetada no título: SAP.")
    if _STACK_ALERT_PATTERNS[2][1].search(title_norm):
        blocking_reasons.append("Stack vetada no título: ServiceNow.")

    # 5. Seniority Gate
    if _SENIOR_TITLE_RE.search(title_norm) and not _NON_SENIOR_TITLE_RE.search(title_norm):
        blocking_reasons.append(
            "Senioridade incompatível: vaga exclusiva de nível Sênior/Liderança no título."
        )

    return GateEvaluation(
        passed=len(blocking_reasons) == 0,
        location_status=location_status,
        language_status=language_status,
        cnh_status=cnh_status,
        stack_alerts=stack_alerts,
        blocking_reasons=blocking_reasons,
    )


def slugify_company_for_filename(company: str) -> str:
    """Normaliza o nome da empresa para uso seguro em nomes de arquivo."""
    nfkd = unicodedata.normalize("NFKD", company or "")
    ascii_text = nfkd.encode("ascii", "ignore").decode("ascii")
    tokens = re.findall(r"[A-Za-z0-9]+", ascii_text)
    return "_".join(tokens) if tokens else "Vaga"


def _candidate_cv_names(title: str, body: str) -> list[str]:
    """Define a ordem de preferência de modelos de CV conforme a vaga."""
    combined_norm = _normalize(f"{title} {body}")
    if _CSHARP_STRONG_RE.search(combined_norm):
        return [
            "Curriculo cobmais.pdf",
            "Curriculo trinks.pdf",
            "Curriculo smart_nx.pdf",
            "Curriculo.pdf",
        ]
    if _PYTHON_AI_RE.search(combined_norm):
        return ["Curriculo ciandt_ai.pdf", "Curriculo.pdf"]
    if _SQL_RE.search(combined_norm):
        return [
            "Curriculo cobmais.pdf",
            "Curriculo trinks.pdf",
            "Curriculo smart_nx.pdf",
            "Curriculo.pdf",
        ]
    if _SUPPORT_RE.search(combined_norm):
        return ["Curriculo esapiens.pdf", "Curriculo.pdf"]
    return ["Curriculo.pdf", "Resume.pdf"]


def _is_excluded_cv(name: str) -> bool:
    lowered = name.lower()
    return any(excluded in lowered for excluded in _EXCLUDED_CV_SUBSTRINGS)


def _resolve_or_compile_pdf(
    pdf_path: Path,
    compile_if_missing: bool,
) -> Path | None:
    """Retorna o PDF se existir, compilando o .typ correspondente quando habilitado."""
    if pdf_path.is_file():
        return pdf_path
    if not compile_if_missing:
        return None

    typ_path = pdf_path.with_suffix(".typ")
    if not typ_path.is_file():
        return None

    try:
        subprocess.run(
            ["typst", "compile", str(typ_path)],
            check=False,
            capture_output=True,
            text=True,
        )
    except (FileNotFoundError, subprocess.SubprocessError):
        return None

    return pdf_path if pdf_path.is_file() else None


def select_and_stage_cv(
    title: str,
    body: str,
    company: str,
    curriculo_dir: Path,
    staging_dir: Path,
    compile_if_missing: bool = False,
) -> tuple[str, str]:
    """Seleciona o melhor CV em `curriculo_dir` e copia renomeado para `staging_dir`."""
    slug = slugify_company_for_filename(company)
    dest_name = f"Curriculo_Leonardo_Coradeli_{slug}.pdf"

    curriculo_path = Path(curriculo_dir)
    staging_path = Path(staging_dir)

    if not curriculo_path.is_dir():
        return ("", dest_name)

    selected_pdf: Path | None = None
    ordered_names = _candidate_cv_names(title, body)
    seen_names: set[str] = set()

    for name in ordered_names:
        seen_names.add(name)
        selected_pdf = _resolve_or_compile_pdf(curriculo_path / name, compile_if_missing)
        if selected_pdf is not None:
            break

    if selected_pdf is None:
        for fallback_name in ("Curriculo.pdf", "Resume.pdf"):
            if fallback_name in seen_names:
                continue
            seen_names.add(fallback_name)
            selected_pdf = _resolve_or_compile_pdf(
                curriculo_path / fallback_name,
                compile_if_missing,
            )
            if selected_pdf is not None:
                break

    if selected_pdf is None:
        for pdf_candidate in sorted(curriculo_path.glob("Curriculo*.pdf")):
            if _is_excluded_cv(pdf_candidate.name):
                continue
            if pdf_candidate.is_file():
                selected_pdf = pdf_candidate
                break

    if selected_pdf is None and compile_if_missing:
        for typ_candidate in sorted(curriculo_path.glob("Curriculo*.typ")):
            if _is_excluded_cv(typ_candidate.name):
                continue
            selected_pdf = _resolve_or_compile_pdf(
                typ_candidate.with_suffix(".pdf"),
                compile_if_missing=True,
            )
            if selected_pdf is not None:
                break

    if selected_pdf is None:
        return ("", dest_name)

    staging_path.mkdir(parents=True, exist_ok=True)
    dest = staging_path / dest_name
    shutil.copy2(selected_pdf, dest)
    return (str(dest), dest.name)
