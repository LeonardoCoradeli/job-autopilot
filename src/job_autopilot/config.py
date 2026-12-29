"""Configuração centralizada do job-autopilot."""

from __future__ import annotations

import os
import shutil
from dataclasses import dataclass, field
from pathlib import Path

_DEFAULT_ORGANIZADOR_DIR = Path("/home/coradeli/Documentos/Organizador de vagas")
_DEFAULT_CURRICULO_DIR = Path("/home/coradeli/Documentos/Curriculo")


def _default_agy_bin() -> str:
    return shutil.which("agy") or "/home/coradeli/.local/bin/agy"


def _default_bun_bin() -> str:
    return shutil.which("bun") or "/home/coradeli/.local/share/mise/installs/bun/latest/bin/bun"


def _default_gh_bin() -> str:
    return shutil.which("gh") or "/usr/bin/gh"


def _parse_float(raw: str | None, default: float) -> float:
    if raw is None or raw.strip() == "":
        return default
    return float(raw.strip())


def _parse_dotenv_stdlib(path: Path) -> dict[str, str]:
    """Parser KEY=VAL minimalista em stdlib usado quando python-dotenv não está instalado."""
    values: dict[str, str] = {}
    if not path.is_file():
        return values

    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].lstrip()
        if "=" not in line:
            continue

        key, raw_val = line.split("=", 1)
        key = key.strip()
        if not key:
            continue

        val = raw_val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        elif " #" in val:
            val = val.split(" #", 1)[0].rstrip()

        values[key] = val

    return values


def _load_env_file(path: Path) -> dict[str, str]:
    """Lê variáveis de um arquivo .env usando python-dotenv com fallback para stdlib."""
    if not path.is_file():
        return {}
    try:
        from dotenv import dotenv_values

        parsed = dotenv_values(path)
        return {k: v for k, v in parsed.items() if k and v is not None}
    except ImportError:
        return _parse_dotenv_stdlib(path)


def _parse_bool(raw: str | None, default: bool) -> bool:
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on", "sim")


def _parse_int(raw: str | None, default: int) -> int:
    if raw is None or raw.strip() == "":
        return default
    return int(raw.strip())


@dataclass(frozen=True)
class Settings:
    """Configurações imutáveis da aplicação carregadas de .env e variáveis de ambiente."""

    project_dir: Path = field(default_factory=Path.cwd)
    nats_url: str = "nats://127.0.0.1:4222"
    nats_stream_events: str = "VAGAS_EVENTS"
    nats_stream_dlq: str = "VAGAS_DLQ"
    telegram_bot_token: str = ""
    telegram_chat_id: str = ""
    telegram_notify_chat_id: str = ""
    notify_window_start: str = "13:00"
    notify_window_end: str = "22:00"
    notify_tz: str = "America/Sao_Paulo"
    flush_interval_minutes: int = 15
    organizador_dir: Path = _DEFAULT_ORGANIZADOR_DIR
    agent_provider: str = "agy_cli"
    agy_project_name: str = "Organizador de vagas"
    agy_bin: str = field(default_factory=_default_agy_bin)
    agy_timeout_seconds: int = 180
    bridge_conversation_id: str = ""
    agent_http_url: str = ""
    agent_http_api_key: str = ""
    agent_http_model: str = ""
    max_applications_per_day: int = 5
    gmail_user: str = ""
    gmail_app_password: str = ""
    gmail_imap_server: str = "imap.gmail.com"
    gmail_imap_port: int = 993
    gmail_idle_mailbox: str = "[Gmail]/All Mail"
    gmail_idle_refresh_minutes: int = 15
    gmail_catchup_days: int = 3
    gmail_sync_enabled: bool = True
    curriculo_dir: Path = _DEFAULT_CURRICULO_DIR
    min_match_score: float = 55.0
    jobs_search_limit: int = 15
    bun_bin: str = field(default_factory=_default_bun_bin)
    gmail_smtp_server: str = "smtp.gmail.com"
    gmail_smtp_port: int = 465
    gh_bin: str = field(default_factory=_default_gh_bin)
    dispatch_dry_run: bool = False

    def __post_init__(self) -> None:
        if not self.telegram_notify_chat_id and self.telegram_chat_id:
            object.__setattr__(self, "telegram_notify_chat_id", self.telegram_chat_id)

    @classmethod
    def from_env(cls, env_path: Path | None = None) -> Settings:
        """Carrega Settings combinando arquivo .env (opcional) e os.environ."""
        if env_path is not None:
            resolved_env = Path(env_path).expanduser().resolve()
            default_project_dir = resolved_env.parent
        else:
            cwd_env = Path.cwd() / ".env"
            repo_root = Path(__file__).resolve().parents[2]
            resolved_env = cwd_env if cwd_env.is_file() else repo_root / ".env"
            default_project_dir = (
                cwd_env.parent if cwd_env.is_file() else repo_root
            )

        file_env = _load_env_file(resolved_env)

        def get(key: str, default: str = "") -> str:
            if key in os.environ:
                return os.environ[key]
            if key in file_env:
                return file_env[key]
            return default

        project_dir_raw = get("PROJECT_DIR")
        project_dir = (
            Path(project_dir_raw).expanduser().resolve()
            if project_dir_raw
            else default_project_dir
        )

        telegram_chat_id = get("TELEGRAM_CHAT_ID")
        telegram_notify_chat_id = get("TELEGRAM_NOTIFY_CHAT_ID") or telegram_chat_id

        organizador_raw = get("ORGANIZADOR_DIR")
        organizador_dir = (
            Path(organizador_raw).expanduser()
            if organizador_raw
            else _DEFAULT_ORGANIZADOR_DIR
        )

        agy_bin = get("AGY_BIN") or _default_agy_bin()
        org_env = _load_env_file(organizador_dir / ".env")
        gmail_user = get("GMAIL_USER") or org_env.get("GMAIL_USER", "").strip()
        gmail_app_password = (
            get("GMAIL_APP_PASSWORD") or org_env.get("GMAIL_APP_PASSWORD", "")
        ).replace(" ", "").strip()

        curriculo_raw = get("CURRICULO_DIR")
        curriculo_dir = (
            Path(curriculo_raw).expanduser()
            if curriculo_raw
            else _DEFAULT_CURRICULO_DIR
        )
        bun_bin = get("BUN_BIN") or _default_bun_bin()
        gh_bin = get("GH_BIN") or _default_gh_bin()

        return cls(
            project_dir=project_dir,
            nats_url=get("NATS_URL", "nats://127.0.0.1:4222") or "nats://127.0.0.1:4222",
            nats_stream_events=get("NATS_STREAM_EVENTS", "VAGAS_EVENTS") or "VAGAS_EVENTS",
            nats_stream_dlq=get("NATS_STREAM_DLQ", "VAGAS_DLQ") or "VAGAS_DLQ",
            telegram_bot_token=get("TELEGRAM_BOT_TOKEN"),
            telegram_chat_id=telegram_chat_id,
            telegram_notify_chat_id=telegram_notify_chat_id,
            notify_window_start=get("NOTIFY_WINDOW_START", "13:00") or "13:00",
            notify_window_end=get("NOTIFY_WINDOW_END", "22:00") or "22:00",
            notify_tz=get("NOTIFY_TZ", "America/Sao_Paulo") or "America/Sao_Paulo",
            flush_interval_minutes=_parse_int(get("FLUSH_INTERVAL_MINUTES"), 15),
            organizador_dir=organizador_dir,
            agent_provider=get("AGENT_PROVIDER", "agy_cli") or "agy_cli",
            agy_project_name=get("AGY_PROJECT_NAME", "Organizador de vagas")
            or "Organizador de vagas",
            agy_bin=agy_bin,
            agy_timeout_seconds=_parse_int(get("AGY_TIMEOUT_SECONDS"), 180),
            bridge_conversation_id=get("BRIDGE_CONVERSATION_ID"),
            agent_http_url=get("AGENT_HTTP_URL"),
            agent_http_api_key=get("AGENT_HTTP_API_KEY"),
            agent_http_model=get("AGENT_HTTP_MODEL"),
            max_applications_per_day=_parse_int(get("MAX_APPLICATIONS_PER_DAY"), 5),
            gmail_user=gmail_user,
            gmail_app_password=gmail_app_password,
            gmail_imap_server=get("GMAIL_IMAP_SERVER", "imap.gmail.com") or "imap.gmail.com",
            gmail_imap_port=_parse_int(get("GMAIL_IMAP_PORT"), 993),
            gmail_idle_mailbox=get("GMAIL_IDLE_MAILBOX", "[Gmail]/All Mail") or "[Gmail]/All Mail",
            gmail_idle_refresh_minutes=_parse_int(get("GMAIL_IDLE_REFRESH_MINUTES"), 15),
            gmail_catchup_days=_parse_int(get("GMAIL_CATCHUP_DAYS"), 3),
            gmail_sync_enabled=_parse_bool(get("GMAIL_SYNC_ENABLED"), True),
            curriculo_dir=curriculo_dir,
            min_match_score=_parse_float(get("MIN_MATCH_SCORE"), 55.0),
            jobs_search_limit=_parse_int(get("JOBS_SEARCH_LIMIT"), 15),
            bun_bin=bun_bin,
            gmail_smtp_server=get("GMAIL_SMTP_SERVER", "smtp.gmail.com") or "smtp.gmail.com",
            gmail_smtp_port=_parse_int(get("GMAIL_SMTP_PORT"), 465),
            gh_bin=gh_bin,
            dispatch_dry_run=_parse_bool(get("DISPATCH_DRY_RUN"), False),
        )
