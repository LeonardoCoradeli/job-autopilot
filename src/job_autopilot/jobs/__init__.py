"""Módulos de avaliação de elegibilidade, seleção de currículo e rascunhos de candidatura."""

from __future__ import annotations

from job_autopilot.jobs.drafts import (
    build_application_drafts,
    extract_application_channels,
)
from job_autopilot.jobs.gates import (
    GateEvaluation,
    evaluate_gates,
    select_and_stage_cv,
    slugify_company_for_filename,
)

__all__ = [
    "GateEvaluation",
    "build_application_drafts",
    "evaluate_gates",
    "extract_application_channels",
    "select_and_stage_cv",
    "slugify_company_for_filename",
]
