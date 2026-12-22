#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SERVICE_SRC="${SCRIPT_DIR}/systemd/job-autopilot-bot.service"
USER_SYSTEMD_DIR="${HOME}/.config/systemd/user"
SERVICE_DST="${USER_SYSTEMD_DIR}/job-autopilot-bot.service"

if [[ ! -f "${SERVICE_SRC}" ]]; then
    echo "Erro: arquivo de unit não encontrado em ${SERVICE_SRC}" >&2
    exit 1
fi

mkdir -p "${USER_SYSTEMD_DIR}"
cp -f "${SERVICE_SRC}" "${SERVICE_DST}"
echo "Unit copiada para: ${SERVICE_DST}"

if command -v systemctl >/dev/null 2>&1; then
    systemctl --user daemon-reload || true
fi

cat <<EOF

Instalação concluída. Execute os comandos abaixo para ativar o serviço:

  systemctl --user enable --now job-autopilot-bot.service
  loginctl enable-linger $USER

Para acompanhar os logs em tempo real:

  journalctl --user -u job-autopilot-bot.service -f
EOF
