"""Cliente assíncrono mínimo para a Telegram Bot API (stdlib + asyncio.to_thread)."""

from __future__ import annotations

import asyncio
import json
import urllib.error
import urllib.request
from typing import Any


class TelegramError(RuntimeError):
    """Erro retornado pela Telegram Bot API ou falha de transporte HTTP."""


def split_message(text: str, limit: int = 3800) -> list[str]:
    """Divide texto longo respeitando quebras de linha e espaços sem perder conteúdo."""
    if limit <= 0:
        raise ValueError("limit deve ser maior que zero")
    if len(text) <= limit:
        return [text]

    chunks: list[str] = []
    remaining = text
    while len(remaining) > limit:
        window = remaining[:limit]
        cut = window.rfind("\n")
        if cut > 0:
            cut += 1
        else:
            cut = window.rfind(" ")
            if cut > 0:
                cut += 1
            else:
                cut = limit
        chunks.append(remaining[:cut])
        remaining = remaining[cut:]

    if remaining:
        chunks.append(remaining)
    return chunks


class TelegramClient:
    """Cliente assíncrono para Telegram Bot API (texto puro ou parse_mode como HTML)."""

    def __init__(self, token: str, timeout: int = 40) -> None:
        self.token = token.strip()
        self.timeout = max(1, int(timeout))
        self.base_url = f"https://api.telegram.org/bot{self.token}"

    def _sync_request(
        self,
        method: str,
        payload: dict[str, Any] | None = None,
        timeout: int | None = None,
    ) -> Any:
        if not self.token:
            raise TelegramError("TELEGRAM_BOT_TOKEN não configurado.")

        url = f"{self.base_url}/{method}"
        body = json.dumps(payload or {}).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=body,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
            method="POST",
        )
        effective_timeout = max(1, int(timeout if timeout is not None else self.timeout))

        try:
            with urllib.request.urlopen(req, timeout=effective_timeout) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace").strip()
            raise TelegramError(f"Telegram HTTP {exc.code}: {detail or exc.reason}") from exc
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise TelegramError(f"Erro de conexão com Telegram: {exc}") from exc

        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise TelegramError(f"Resposta JSON inválida do Telegram: {exc}") from exc

        if not data.get("ok"):
            desc = data.get("description") or "Erro desconhecido da Telegram API"
            raise TelegramError(str(desc))
        return data.get("result")

    async def _request(
        self,
        method: str,
        payload: dict[str, Any] | None = None,
        timeout: int | None = None,
    ) -> Any:
        return await asyncio.to_thread(self._sync_request, method, payload, timeout)

    async def get_me(self) -> dict[str, Any]:
        """Retorna metadados do bot autenticado."""
        result = await self._request("getMe")
        return dict(result or {})

    async def get_updates(
        self, offset: int | None = None, timeout: int = 25
    ) -> list[dict[str, Any]]:
        """Busca updates via long-polling."""
        payload: dict[str, Any] = {
            "timeout": max(0, int(timeout)),
            "allowed_updates": [
                "message",
                "channel_post",
                "my_chat_member",
                "callback_query",
            ],
        }
        if offset is not None:
            payload["offset"] = int(offset)

        http_timeout = max(self.timeout, int(timeout) + 10)
        result = await self._request("getUpdates", payload, timeout=http_timeout)
        return list(result or [])

    async def send_message(
        self,
        chat_id: str | int,
        text: str,
        reply_markup: dict[str, Any] | None = None,
        parse_mode: str | None = None,
    ) -> list[dict[str, Any]]:
        """Envia mensagem via Telegram Bot API, dividindo se exceder 3800 chars."""
        chunks = split_message(text)
        responses: list[dict[str, Any]] = []
        last_idx = len(chunks) - 1

        for idx, chunk in enumerate(chunks):
            payload: dict[str, Any] = {
                "chat_id": str(chat_id),
                "text": chunk,
                "disable_web_page_preview": True,
            }
            if parse_mode:
                payload["parse_mode"] = parse_mode
            if reply_markup is not None and idx == last_idx:
                payload["reply_markup"] = reply_markup
            try:
                res = await self._request("sendMessage", payload)
            except TelegramError as exc:
                if parse_mode and "can't parse entities" in str(exc).lower():
                    fallback_payload = dict(payload)
                    fallback_payload.pop("parse_mode", None)
                    res = await self._request("sendMessage", fallback_payload)
                else:
                    raise
            responses.append(dict(res or {}))
        return responses

    async def answer_callback_query(
        self, callback_query_id: str, text: str = ""
    ) -> bool:
        """Confirma recebimento de clique em botão inline."""
        payload: dict[str, Any] = {"callback_query_id": callback_query_id}
        if text:
            payload["text"] = text[:200]
        result = await self._request("answerCallbackQuery", payload)
        return bool(result)

    async def set_my_commands(self, commands: list[dict[str, str]]) -> bool:
        """Registra o menu de comandos '/' do bot no Telegram."""
        result = await self._request("setMyCommands", {"commands": commands})
        return bool(result)

    async def send_chat_action(
        self, chat_id: str | int, action: str = "typing"
    ) -> bool:
        """Envia indicador visual (ex.: 'typing') no chat do Telegram."""
        result = await self._request(
            "sendChatAction", {"chat_id": str(chat_id), "action": action}
        )
        return bool(result)
