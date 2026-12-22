"""Cliente assíncrono para a CLI github-br-search (Bun)."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any


class GitHubBrClient:
    """Wrapper assíncrono sobre a CLI TypeScript `github-br-search` executada via Bun."""

    def __init__(
        self,
        organizador_dir: Path,
        bun_bin: str = "bun",
        timeout: float = 60.0,
    ) -> None:
        self.organizador_dir = Path(organizador_dir)
        self.bun_bin = bun_bin
        self.timeout = float(timeout)
        self.cli_path = (
            self.organizador_dir
            / ".agents"
            / "skills"
            / "github-br-search"
            / "cli"
            / "src"
            / "cli.ts"
        )

    async def _run_cli(self, *args: str) -> Any:
        cmd = [self.bun_bin, "run", str(self.cli_path), *args]
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=str(self.organizador_dir),
        )
        try:
            stdout_b, stderr_b = await asyncio.wait_for(
                proc.communicate(), timeout=self.timeout
            )
        except TimeoutError as exc:
            try:
                proc.kill()
                await proc.wait()
            except ProcessLookupError:
                pass
            raise TimeoutError(
                f"Timeout executando github-br-search após {self.timeout}s"
            ) from exc

        stdout = stdout_b.decode("utf-8", errors="replace").strip()
        stderr = stderr_b.decode("utf-8", errors="replace").strip()

        if proc.returncode != 0:
            detail = stderr or stdout or f"exit {proc.returncode}"
            raise RuntimeError(f"github-br-search falhou ({proc.returncode}): {detail}")

        if not stdout:
            return {}

        return json.loads(stdout)

    async def search(
        self, query: str, remote: bool = True, limit: int = 15
    ) -> list[dict[str, Any]]:
        """Busca issues de vagas nos repositórios brasileiros do GitHub."""
        args = [
            "search",
            "--query",
            query,
            *(("--remote",) if remote else ()),
            "--limit",
            str(limit),
            "--format",
            "json",
        ]
        data = await self._run_cli(*args)

        if isinstance(data, list):
            return [dict(item) for item in data if isinstance(item, dict)]

        if isinstance(data, dict):
            if "error" in data and "results" not in data and "items" not in data:
                raise RuntimeError(str(data["error"]))
            raw_items = data.get("results") if "results" in data else data.get("items")
            if isinstance(raw_items, list):
                return [dict(item) for item in raw_items if isinstance(item, dict)]
            return []

        raise ValueError(
            f"Resposta inesperada do github-br-search search: {type(data).__name__}"
        )

    async def detail(self, url_or_ref: str) -> dict[str, Any]:
        """Obtém os detalhes completos de uma issue de vaga."""
        data = await self._run_cli("detail", url_or_ref, "--format", "json")
        if not isinstance(data, dict):
            raise TypeError(
                f"Resposta inesperada do github-br-search detail: {type(data).__name__}"
            )
        if "error" in data and "title" not in data:
            raise RuntimeError(str(data["error"]))
        return data
