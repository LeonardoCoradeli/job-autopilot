#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
USER_SYSTEMD_DIR="${HOME}/.config/systemd/user"
SERVICES=(
    "job-autopilot-nats.service"
    "job-autopilot-bot.service"
    "job-autopilot-gmail.service"
    "job-autopilot-jobs.service"
    "job-autopilot-jobs.timer"
)

for unit in "${SERVICES[@]}"; do
    src="${SCRIPT_DIR}/systemd/${unit}"
    if [[ ! -f "${src}" ]]; then
        echo "Erro: arquivo de unit não encontrado em ${src}" >&2
        exit 1
    fi
done

mkdir -p "${USER_SYSTEMD_DIR}"

for unit in "${SERVICES[@]}"; do
    src="${SCRIPT_DIR}/systemd/${unit}"
    dst="${USER_SYSTEMD_DIR}/${unit}"
    cp -f "${src}" "${dst}"
    echo "Unit copiada para: ${dst}"
done

if command -v systemctl >/dev/null 2>&1; then
    systemctl --user daemon-reload || true
fi

cat <<EOF

Instalação concluída. Execute os comandos abaixo para ativar os serviços no boot:

  systemctl --user enable --now podman.socket podman-restart.service job-autopilot-nats.service job-autopilot-bot.service job-autopilot-gmail.service job-autopilot-jobs.timer
  loginctl enable-linger \$USER

Para acompanhar os logs em tempo real:

  journalctl --user -u job-autopilot-nats.service -u job-autopilot-bot.service -u job-autopilot-gmail.service -u job-autopilot-jobs.service -f
EOF
