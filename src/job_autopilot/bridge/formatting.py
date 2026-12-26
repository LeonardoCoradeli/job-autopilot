"""Utilitários seguros de formatação Telegram HTML e conversão Markdown -> HTML."""

from __future__ import annotations

import html
import re
from typing import Any

_FENCED_CODE_RE = re.compile(r"```([^\n`]*)\n(.*?)```", re.DOTALL)
_INLINE_FENCED_RE = re.compile(r"```([^`\n]+)```")
_INLINE_CODE_RE = re.compile(r"`([^`\n]+)`")
_LINK_RE = re.compile(
    r"\[([^\[\]\n]+)\]\((https?://(?:[^\s()<>\"']|\([^\s()<>\"']*\))+)\)"
)
_HEADING_RE = re.compile(r"^#{1,6}\s+(.+)$", re.MULTILINE)
_BOLD_RE = re.compile(r"\*\*(?=\S)(.+?)(?<=\S)\*\*")
_STRIKE_RE = re.compile(r"~~(?=\S)(.+?)(?<=\S)~~")
_SPOILER_RE = re.compile(r"\|\|(?=\S)(.+?)(?<=\S)\|\|")
_ITALIC_UNDER_RE = re.compile(r"(?<!\w)__(?=\S)(.+?)(?<=\S)__(?!\w)")
_ITALIC_STAR_RE = re.compile(r"(?<![\w*])\*(?![\s*])(.+?)(?<![\s*])\*(?![\w*])")

__all__ = [
    "code",
    "esc",
    "esc_attr",
    "link",
    "markdown_to_telegram_html",
    "quote",
    "quote_plain",
    "spoiler",
]


def esc(text: Any) -> str:
    """Escapa caracteres HTML de texto (&, <, >) para Telegram parse_mode='HTML'."""
    return html.escape(str(text or ""), quote=False)


def esc_attr(text: Any) -> str:
    """Escapa texto para uso seguro dentro de atributos HTML (ex.: href=\"...\")."""
    return html.escape(str(text or ""), quote=True)


def link(url: str, label: str) -> str:
    """Gera tag <a> segura para Telegram HTML."""
    return f'<a href="{esc_attr(url)}">{esc(label)}</a>'


def code(text: Any) -> str:
    """Gera trecho monoespaçado inline <code>...</code> escapado."""
    return f"<code>{esc(text)}</code>"


def quote(escaped_html: str, expandable: bool = False) -> str:
    """Envolve HTML já escapado em <blockquote> (opcionalmente expandable)."""
    if expandable:
        return f"<blockquote expandable>{escaped_html}</blockquote>"
    return f"<blockquote>{escaped_html}</blockquote>"


def quote_plain(text: Any, expandable: bool = False) -> str:
    """Escapa texto puro e envolve em <blockquote>."""
    return quote(esc(text), expandable=expandable)


def spoiler(text: Any) -> str:
    """Gera trecho oculto <tg-spoiler>...</tg-spoiler> escapado."""
    return f"<tg-spoiler>{esc(text)}</tg-spoiler>"


def markdown_to_telegram_html(text: str) -> str:
    """Converte Markdown comum em Telegram HTML válido com proteção contra tags quebradas."""
    if not text:
        return ""

    normalized = str(text).replace("\r\n", "\n")
    placeholders: dict[str, str] = {}
    counter = 0

    def _store(rendered_html: str) -> str:
        nonlocal counter
        token = f"\x00TGPH{counter}\x00"
        counter += 1
        placeholders[token] = rendered_html
        return token

    # 1. Protege blocos cercados ```lang\n...\n``` e ```...```
    def _replace_fenced(match: re.Match[str]) -> str:
        raw_lang = match.group(1).strip()
        body = match.group(2).rstrip("\n")
        if raw_lang:
            lang_token = raw_lang.split()[0]
            return _store(
                f'<pre><code class="language-{esc_attr(lang_token)}">{esc(body)}</code></pre>'
            )
        return _store(f"<pre>{esc(body)}</pre>")

    normalized = _FENCED_CODE_RE.sub(_replace_fenced, normalized)
    normalized = _INLINE_FENCED_RE.sub(
        lambda m: _store(f"<pre>{esc(m.group(1))}</pre>"), normalized
    )

    # 2. Protege código inline `...`
    normalized = _INLINE_CODE_RE.sub(lambda m: _store(code(m.group(1))), normalized)

    # 3. Escapa HTML no texto restante
    out = esc(normalized)

    # 4. Converte [label](https?://...) protegendo o atributo href contra regras inline
    def _replace_link(match: re.Match[str]) -> str:
        label_html = match.group(1)
        raw_url = html.unescape(match.group(2))
        open_tag = _store(f'<a href="{esc_attr(raw_url)}">')
        return f"{open_tag}{label_html}</a>"

    out = _LINK_RE.sub(_replace_link, out)

    # 5. Headings (# ... -> <b>...</b>)
    out = _HEADING_RE.sub(lambda m: f"<b>{m.group(1).strip()}</b>", out)

    # 6. Negrito, tachado e spoiler
    out = _BOLD_RE.sub(r"<b>\1</b>", out)
    out = _STRIKE_RE.sub(r"<s>\1</s>", out)
    out = _SPOILER_RE.sub(r"<tg-spoiler>\1</tg-spoiler>", out)

    # 7. Itálico (__...__ e *...*) sem quebrar snake_case nem bordas com espaço
    out = _ITALIC_UNDER_RE.sub(r"<i>\1</i>", out)
    out = _ITALIC_STAR_RE.sub(r"<i>\1</i>", out)

    # 8. Agrupa linhas consecutivas iniciadas por "&gt; " em <blockquote>...</blockquote>
    lines = out.split("\n")
    grouped_lines: list[str] = []
    quote_buf: list[str] = []

    for line in lines:
        if line.startswith("&gt; "):
            quote_buf.append(line[5:])
        else:
            if quote_buf:
                grouped_lines.append(quote("\n".join(quote_buf)))
                quote_buf.clear()
            grouped_lines.append(line)

    if quote_buf:
        grouped_lines.append(quote("\n".join(quote_buf)))

    out = "\n".join(grouped_lines)

    # 9. Restaura placeholders de blocos, código inline e abertura de links
    for token, rendered_html in placeholders.items():
        out = out.replace(token, rendered_html)

    return out
