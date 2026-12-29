"""Daemon Telegram + loop periódico de flush e CLI (`--discover`, `--test-notify`)."""

from __future__ import annotations

import argparse
import asyncio
import inspect
import logging
import signal
import sys
from collections.abc import Awaitable, Callable
from typing import Any

from job_autopilot.agent.provider import build_agent_provider
from job_autopilot.bridge.digest import flush_digest
from job_autopilot.bridge.formatting import esc
from job_autopilot.bridge.router import CommandRouter
from job_autopilot.bridge.telegram_api import TelegramClient, TelegramError
from job_autopilot.config import Settings
from job_autopilot.messaging import NatsJetStreamBus

logger = logging.getLogger("job_autopilot.bridge.bot")

BOT_COMMANDS: list[dict[str, str]] = [
    {"command": "ajuda", "description": "Lista comandos disponíveis"},
    {"command": "status", "description": "Status do NATS, janela e DLQ"},
    {"command": "detalhes", "description": "Diagnóstico detalhado do sistema"},
    {"command": "funil", "description": "Consulta vagas no vagas.db"},
    {"command": "buscar", "description": "Busca vagas diretas no GitHub BR"},
    {"command": "email", "description": "Varredura imediata de e-mails"},
    {"command": "testar", "description": "Envia e-mail de teste com PDF para você"},
    {"command": "atualizar", "description": "Entrega novidades e buffer agora"},
    {"command": "fila", "description": "Lista vagas pendentes e lotes"},
    {"command": "erros", "description": "Lista itens na Dead-Letter Queue"},
    {"command": "reprocessar", "description": "Reenvia itens da DLQ para a fila"},
]


def _build_nats_bus(settings: Settings) -> NatsJetStreamBus:
    """Instancia `NatsJetStreamBus` compatível com diferentes assinaturas de construtor."""
    if hasattr(NatsJetStreamBus, "from_settings"):
        return NatsJetStreamBus.from_settings(settings)  # type: ignore[attr-defined]

    sig = inspect.signature(NatsJetStreamBus.__init__)
    params = [name for name in sig.parameters if name != "self"]
    if "settings" in params:
        return NatsJetStreamBus(settings=settings)  # type: ignore[call-arg]
    if len(params) == 1:
        return NatsJetStreamBus(settings)  # type: ignore[call-arg]

    kwargs: dict[str, Any] = {}
    attr_map = (
        ("nats_url", "nats_url"),
        ("url", "nats_url"),
        ("stream_events", "nats_stream_events"),
        ("stream_dlq", "nats_stream_dlq"),
        ("notify_tz", "notify_tz"),
    )
    for param_name, attr_name in attr_map:
        if param_name in params and hasattr(settings, attr_name):
            kwargs[param_name] = getattr(settings, attr_name)
    return NatsJetStreamBus(**kwargs)  # type: ignore[call-arg]


def _parse_offset(raw: Any) -> int | None:
    if raw is None:
        return None
    if isinstance(raw, int):
        return raw
    if isinstance(raw, dict):
        raw = raw.get("offset") or raw.get("value")
        if raw is None:
            return None
    try:
        return int(str(raw).strip())
    except (TypeError, ValueError):
        return None


async def _run_discover(settings: Settings) -> int:
    if not settings.telegram_bot_token:
        print("Erro: TELEGRAM_BOT_TOKEN não configurado no ambiente.", file=sys.stderr)
        return 1

    tg = TelegramClient(settings.telegram_bot_token)
    me = await tg.get_me()
    print(f"Bot conectado: @{me.get('username', '?')} (id={me.get('id', '?')})")

    updates = await tg.get_updates(timeout=1)
    if not updates:
        print(
            "Nenhum update recente encontrado. Envie uma mensagem ao bot ou no canal e rode `--discover` novamente."
        )
        return 0

    seen: dict[str, str] = {}
    for upd in updates:
        msg = (
            upd.get("message")
            or upd.get("channel_post")
            or upd.get("my_chat_member")
            or {}
        )
        chat = msg.get("chat") or {}
        cid = chat.get("id")
        if cid is not None:
            label = chat.get("title") or chat.get("username") or chat.get("first_name") or ""
            ctype = chat.get("type", "?")
            seen[str(cid)] = f"type={ctype}, nome={label!r}"

    print("Chat IDs encontrados:")
    for cid, desc in seen.items():
        print(f"  {cid} ({desc})")
    return 0


async def _run_test_notify(settings: Settings, message: str) -> int:
    if not settings.telegram_bot_token:
        print("Erro: TELEGRAM_BOT_TOKEN não configurado no ambiente.", file=sys.stderr)
        return 1

    dest = str(
        settings.telegram_notify_chat_id or settings.telegram_chat_id or ""
    ).strip()
    if not dest:
        print(
            "Erro: TELEGRAM_NOTIFY_CHAT_ID e TELEGRAM_CHAT_ID não configurados.",
            file=sys.stderr,
        )
        return 1

    tg = TelegramClient(settings.telegram_bot_token)
    await tg.send_message(dest, message)
    print(f"Notificação de teste enviada para {dest}.")
    return 0


async def _digest_loop(
    bus: NatsJetStreamBus,
    tg: TelegramClient,
    settings: Settings,
    stop_event: asyncio.Event,
) -> None:
    interval_sec = max(10, int(settings.flush_interval_minutes) * 60)
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_sec)
            break
        except TimeoutError:
            pass

        try:
            res = await flush_digest(bus, tg, settings)
            logger.debug("Resultado flush_digest: %s", res)
        except Exception:
            logger.exception("Erro no loop periódico de digest")


async def _typing_loop(
    tg: TelegramClient,
    chat_id: str | int,
    stop_event: asyncio.Event,
) -> None:
    while not stop_event.is_set():
        try:
            await tg.send_chat_action(chat_id, "typing")
        except Exception:  # noqa: BLE001, S110
            pass
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=4.0)
            break
        except TimeoutError:
            pass


def _supports_kwarg(fn: Any, kwarg: str) -> bool:
    try:
        params = inspect.signature(fn).parameters.values()
    except (TypeError, ValueError):
        return False
    return any(
        p.name == kwarg or p.kind == inspect.Parameter.VAR_KEYWORD
        for p in params
    )


async def _send_html(
    tg: TelegramClient,
    chat_id: str | int,
    text: str,
    *,
    reply_markup: dict[str, Any] | None = None,
    include_reply_markup: bool = False,
) -> Any:
    """Envia mensagem com parse_mode='HTML' quando suportado pelo cliente."""
    send_kwargs: dict[str, Any] = {}
    if (include_reply_markup or reply_markup is not None) and _supports_kwarg(
        tg.send_message, "reply_markup"
    ):
        send_kwargs["reply_markup"] = reply_markup
    if _supports_kwarg(tg.send_message, "parse_mode"):
        send_kwargs["parse_mode"] = "HTML"
    return await tg.send_message(chat_id, text, **send_kwargs)


async def _handle_update(
    update: dict[str, Any],
    router: CommandRouter,
    tg: TelegramClient,
) -> None:
    msg = update.get("message")
    if isinstance(msg, dict):
        chat = msg.get("chat") or {}
        chat_id = chat.get("id")
        text = msg.get("text") or ""
        if chat_id is not None and text:
            if not router.is_allowed(chat_id):
                return
            logger.info("Mensagem recebida de %s: %s", chat_id, text[:80])
            lower = text.strip().lower()
            is_refresh_cmd = (
                lower == "/atualizar" or "atualiz" in lower or "novidad" in lower
            )
            if lower.startswith("/email"):
                await _send_html(
                    tg, chat_id, "<i>⏳ Verificando e-mails no Gmail...</i>"
                )
            elif lower == "/buscar":
                await _send_html(
                    tg, chat_id, "<i>🔍 Buscando vagas diretas no GitHub BR...</i>"
                )
            elif (
                lower.startswith(("/testar", "testar "))
                or lower == "testar"
            ):
                await _send_html(
                    tg,
                    chat_id,
                    "<i>🧪 Enviando e-mail de teste para seu Gmail...</i>",
                )
            elif lower.startswith("sim "):
                await _send_html(
                    tg, chat_id, "<i>📤 Processando envio de candidatura(s)...</i>"
                )
            elif is_refresh_cmd:
                await _send_html(
                    tg, chat_id, "<i>🔄 Verificando atualizações...</i>"
                )

            typing_stop = asyncio.Event()
            typing_task = asyncio.create_task(_typing_loop(tg, chat_id, typing_stop))
            try:
                reply_text, reply_markup = await router.handle_message(chat_id, text)
            except Exception as exc:
                logger.exception("Erro ao processar mensagem de %s", chat_id)
                reply_text = f"<b>❌ Erro ao processar comando:</b> {esc(str(exc))}"
                reply_markup = None
            finally:
                typing_stop.set()
                typing_task.cancel()
                try:
                    await typing_task
                except asyncio.CancelledError:
                    pass

            if reply_text:
                await _send_html(
                    tg,
                    chat_id,
                    reply_text,
                    reply_markup=reply_markup,
                    include_reply_markup=True,
                )
            logger.info("Resposta enviada para %s", chat_id)
        return

    cb = update.get("callback_query")
    if isinstance(cb, dict):
        cb_id = str(cb.get("id") or "")
        cb_msg = cb.get("message") or {}
        chat = cb_msg.get("chat") or {}
        chat_id = chat.get("id") or (cb.get("from") or {}).get("id")
        data = str(cb.get("data") or "")
        if chat_id is not None and cb_id:
            if not router.is_allowed(chat_id):
                return
            toast, reply_text = await router.handle_callback(chat_id, data)
            await tg.answer_callback_query(cb_id, text=toast)
            if reply_text:
                await _send_html(tg, chat_id, reply_text)


async def run_bot(settings: Settings) -> None:
    """Executa o daemon Telegram + NATS JetStream até receber SIGINT/SIGTERM."""
    if not settings.telegram_bot_token:
        raise RuntimeError("TELEGRAM_BOT_TOKEN não configurado.")

    bus = _build_nats_bus(settings)
    await bus.connect()
    await bus.ensure_topology()

    tg = TelegramClient(settings.telegram_bot_token)
    try:
        await tg.set_my_commands(BOT_COMMANDS)
    except TelegramError as exc:
        logger.warning("Falha ao registrar menu de comandos do Telegram: %s", exc)
    agent = build_agent_provider(settings)

    email_refresh_callback: Callable[..., Awaitable[dict[str, Any]]] | None = None
    jobs_refresh_callback: Callable[[], Awaitable[dict[str, Any]]] | None = None
    dispatch_callback: Callable[[Any], Awaitable[Any]] | None = None
    test_dispatch_callback: Callable[[Any], Awaitable[Any]] | None = None
    refresh_callbacks: list[Callable[..., Awaitable[dict[str, Any]]]] = []
    if settings.gmail_user.strip() and settings.gmail_app_password.strip():
        from job_autopilot.email.worker import GmailWatcher

        async def _check_gmail(days: int | None = None) -> dict[str, Any]:
            return await GmailWatcher(bus, settings).run_catchup_scan(
                days=days,
                include_secondary=True,
            )

        email_refresh_callback = _check_gmail
        refresh_callbacks.append(_check_gmail)

        try:
            from job_autopilot.dispatch.dispatcher import ApplicationDispatcher
        except ImportError:
            ApplicationDispatcher = None  # type: ignore[assignment,misc]

        if ApplicationDispatcher is not None:
            dispatcher = ApplicationDispatcher(bus, settings)
            dispatch_callback = dispatcher.dispatch_action
            test_dispatch_callback = dispatcher.send_test_to_self

    try:
        from job_autopilot.jobs.pipeline import JobsPipeline
    except ImportError:
        JobsPipeline = None  # type: ignore[assignment,misc]

    if JobsPipeline is not None:

        async def _search_jobs() -> dict[str, Any]:
            return await JobsPipeline(bus, settings).run_search()

        jobs_refresh_callback = _search_jobs
        refresh_callbacks.append(_search_jobs)

    router = CommandRouter(
        bus,
        settings,
        agent,
        tg=tg,
        dispatch_callback=dispatch_callback,
        test_dispatch_callback=test_dispatch_callback,
        refresh_callbacks=refresh_callbacks,
        email_refresh_callback=email_refresh_callback,
        jobs_refresh_callback=jobs_refresh_callback,
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    digest_task = asyncio.create_task(
        _digest_loop(bus, tg, settings, stop_event), name="digest_flush_loop"
    )

    try:
        offset = _parse_offset(
            await bus.kv_get("vagas_state", "telegram_update_offset")
        )
        logger.info("Bot Telegram iniciado (offset inicial=%s)", offset)

        while not stop_event.is_set():
            try:
                updates = await tg.get_updates(offset=offset, timeout=25)
            except TelegramError as exc:
                logger.warning("Erro no polling do Telegram: %s", exc)
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=5)
                except TimeoutError:
                    pass
                continue
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Erro inesperado no polling do Telegram")
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=5)
                except TimeoutError:
                    pass
                continue

            for upd in updates:
                upd_id = upd.get("update_id")
                if isinstance(upd_id, int):
                    offset = upd_id + 1
                    await bus.kv_put(
                        "vagas_state", "telegram_update_offset", str(offset)
                    )
                try:
                    await _handle_update(upd, router, tg)
                except Exception:
                    logger.exception("Erro processando update_id=%s", upd_id)
    finally:
        stop_event.set()
        digest_task.cancel()
        try:
            await digest_task
        except asyncio.CancelledError:
            pass
        await bus.close()
        logger.info("Bot Telegram encerrado com segurança.")


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="job-autopilot-bot",
        description="Ponte Telegram + NATS JetStream para o Job Autopilot.",
    )
    parser.add_argument(
        "--discover",
        action="store_true",
        help="Descobre o username do bot e chat IDs de updates recentes.",
    )
    parser.add_argument(
        "--test-notify",
        metavar="MSG",
        help="Envia uma mensagem de teste para o chat/canal de notificações.",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Nível de log (padrão: INFO).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """Ponto de entrada CLI do bot."""
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    settings = Settings.from_env()

    if args.discover:
        return asyncio.run(_run_discover(settings))

    if args.test_notify is not None:
        return asyncio.run(_run_test_notify(settings, args.test_notify))

    try:
        asyncio.run(run_bot(settings))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
