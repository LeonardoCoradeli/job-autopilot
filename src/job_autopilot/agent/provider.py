"""Camada de provedor de agente para o job-autopilot."""

from __future__ import annotations

import asyncio
import json
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

from job_autopilot.config import Settings


@dataclass(slots=True)
class AgentReply:
    """Resposta normalizada retornada por qualquer provedor de agente."""

    text: str
    conversation_id: Optional[str] = None
    error: Optional[str] = None


class AgentProvider:
    """Interface base para provedores de agente."""

    async def ask(
        self, prompt: str, conversation_id: Optional[str] = None
    ) -> AgentReply:
        """Envia um prompt ao agente e retorna a resposta estruturada."""
        raise NotImplementedError


class AgyCliProvider(AgentProvider):
    """Provedor que executa o CLI local `agy` de forma serializada (1 turno por vez)."""

    def __init__(
        self,
        project_name: str,
        agy_bin: str = "agy",
        organizador_dir: Path | str = ".",
        timeout_seconds: int = 180,
    ) -> None:
        self.project_name = project_name
        self.agy_bin = agy_bin
        self.organizador_dir = Path(organizador_dir)
        self.timeout_seconds = max(1, int(timeout_seconds))
        self._lock = asyncio.Lock()

    def build_command(
        self, prompt: str, conversation_id: Optional[str] = None
    ) -> list[str]:
        """Monta a linha de comando exata para invocação headless do `agy`."""
        return [
            self.agy_bin,
            "--project",
            self.project_name,
            *(("--conversation", conversation_id) if conversation_id else ()),
            "-p",
            prompt,
            "--output-format",
            "text",
            "--print-timeout",
            f"{self.timeout_seconds}s",
        ]

    async def ask(
        self, prompt: str, conversation_id: Optional[str] = None
    ) -> AgentReply:
        cmd = self.build_command(prompt, conversation_id=conversation_id)
        async with self._lock:
            try:
                proc = await asyncio.create_subprocess_exec(
                    *cmd,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    cwd=str(self.organizador_dir),
                )
            except FileNotFoundError:
                return AgentReply(
                    text="",
                    conversation_id=conversation_id,
                    error=f"Binário agy não encontrado: {self.agy_bin}",
                )
            except OSError as exc:
                return AgentReply(
                    text="",
                    conversation_id=conversation_id,
                    error=f"Falha ao iniciar agy: {exc}",
                )

            try:
                stdout_bytes, stderr_bytes = await asyncio.wait_for(
                    proc.communicate(),
                    timeout=self.timeout_seconds + 15,
                )
            except asyncio.TimeoutError:
                try:
                    proc.kill()
                    await proc.wait()
                except ProcessLookupError:
                    pass
                return AgentReply(
                    text="",
                    conversation_id=conversation_id,
                    error=f"Timeout após {self.timeout_seconds}s aguardando resposta do agy.",
                )

        stdout_text = stdout_bytes.decode("utf-8", errors="replace").strip()
        stderr_text = stderr_bytes.decode("utf-8", errors="replace").strip()

        if proc.returncode != 0:
            err_detail = stderr_text or f"agy encerrou com código {proc.returncode}"
            return AgentReply(
                text=stdout_text,
                conversation_id=conversation_id,
                error=err_detail,
            )

        return AgentReply(
            text=stdout_text,
            conversation_id=conversation_id,
            error=None,
        )


def _normalize_completions_url(base_url: str) -> str:
    cleaned = base_url.strip().rstrip("/")
    if cleaned.endswith("/v1/chat/completions"):
        return cleaned
    if cleaned.endswith("/v1"):
        return f"{cleaned}/chat/completions"
    return f"{cleaned}/v1/chat/completions"


class HttpAgentProvider(AgentProvider):
    """Provedor compatível com `/v1/chat/completions` (Home Lab / Raspberry Pi / VPS)."""

    def __init__(
        self,
        base_url: str,
        api_key: str = "",
        model: str = "",
        timeout_seconds: int = 120,
    ) -> None:
        self.base_url = base_url
        self.endpoint_url = _normalize_completions_url(base_url) if base_url else ""
        self.api_key = api_key
        self.model = model
        self.timeout_seconds = max(1, int(timeout_seconds))

    def _post_sync(
        self, prompt: str, conversation_id: Optional[str] = None
    ) -> AgentReply:
        if not self.endpoint_url:
            return AgentReply(
                text="",
                conversation_id=conversation_id,
                error="AGENT_HTTP_URL não configurado.",
            )

        payload: dict[str, Any] = {
            "messages": [{"role": "user", "content": prompt}],
        }
        if self.model:
            payload["model"] = self.model
        if conversation_id:
            payload["user"] = conversation_id

        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"

        req = urllib.request.Request(
            self.endpoint_url,
            data=json.dumps(payload).encode("utf-8"),
            headers=headers,
            method="POST",
        )

        try:
            with urllib.request.urlopen(req, timeout=self.timeout_seconds) as resp:
                raw_body = resp.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace").strip()
            return AgentReply(
                text="",
                conversation_id=conversation_id,
                error=f"HTTP {exc.code}: {detail or exc.reason}",
            )
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            return AgentReply(
                text="",
                conversation_id=conversation_id,
                error=f"Erro de conexão HTTP: {exc}",
            )

        try:
            data = json.loads(raw_body)
            choices = data.get("choices") or []
            message = choices[0]["message"] if choices else {}
            content = str(message.get("content") or "").strip()
            returned_conv = data.get("conversation_id") or conversation_id
        except (json.JSONDecodeError, KeyError, IndexError, TypeError) as exc:
            return AgentReply(
                text="",
                conversation_id=conversation_id,
                error=f"Resposta inválida da API HTTP: {exc}",
            )

        return AgentReply(
            text=content,
            conversation_id=returned_conv,
            error=None,
        )

    async def ask(
        self, prompt: str, conversation_id: Optional[str] = None
    ) -> AgentReply:
        return await asyncio.to_thread(self._post_sync, prompt, conversation_id)


def build_agent_provider(settings: Settings) -> AgentProvider:
    """Instancia o provedor de agente configurado em `Settings`."""
    provider_name = (settings.agent_provider or "agy_cli").strip().lower()
    if provider_name in {"agy", "agy_cli"}:
        return AgyCliProvider(
            project_name=settings.agy_project_name,
            agy_bin=settings.agy_bin,
            organizador_dir=settings.organizador_dir,
            timeout_seconds=settings.agy_timeout_seconds,
        )
    if provider_name in {"http", "http_api", "openai"}:
        return HttpAgentProvider(
            base_url=settings.agent_http_url,
            api_key=settings.agent_http_api_key,
            model=settings.agent_http_model,
            timeout_seconds=settings.agy_timeout_seconds,
        )
    raise ValueError(f"Provedor de agente desconhecido: {settings.agent_provider}")
