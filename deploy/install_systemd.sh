#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
USER_SYSTEMD_DIR="${HOME}/.config/systemd/user"
SERVICES=("job-autopilot-bot.service" "job-autopilot-gmail.service")

for service in "${SERVICES[@]}"; do
    src="${SCRIPT_DIR}/systemd/${service}"
    if [[ ! -f "${src}" ]]; then
        echo "Erro: arquivo de unit não encontrado em ${src}" >&2
        exit 1
    fi
done

mkdir -p "${USER_SYSTEMD_DIR}"

for service in "${SERVICES[@]}"; do
    src="${SCRIPT_DIR}/systemd/${service}"
    dst="${USER_SYSTEMD_DIR}/${service}"
    cp -f "${src}" "${dst}"
    echo "Unit copiada para: ${dst}"
done

if command -v systemctl >/dev/null 2>&1; then
    systemctl --user daemon-reload || true
fi

cat <<EOF

Instalação concluída. Execute os comandos abaixo para ativar os serviços:

  systemctl --user enable --now job-autopilot-bot.service
  systemctl --user enable --now job-autopilot-gmail.service
  loginctl enable-linger $USER

Para acompanhar os logs em tempo real:

  journalctl --user -u job-autopilot-bot.service -u job-autopilot-gmail.service -f
EOF
