#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV_PYTHON="$PROJECT_ROOT/.venv/bin/python"
WINDOWS_VENV_PYTHON="$PROJECT_ROOT/.venv/Scripts/python.exe"
UNAME="$(uname -s)"

if [[ -x "$VENV_PYTHON" ]]; then
  PYTHON="$VENV_PYTHON"
elif [[ -x "$WINDOWS_VENV_PYTHON" ]]; then
  PYTHON="$WINDOWS_VENV_PYTHON"
elif command -v python3 >/dev/null 2>&1; then
  PYTHON="python3"
else
  PYTHON="python"
fi

open_terminal() {
  local title="$1"
  local command="$2"
  local escaped_command
  escaped_command="${command//\\/\\\\}"
  escaped_command="${escaped_command//\"/\\\"}"

  if [[ "$UNAME" == MINGW* || "$UNAME" == MSYS* || "$UNAME" == CYGWIN* ]]; then
    local windows_project_root
    local windows_python
    windows_project_root="$(cygpath -w "$PROJECT_ROOT")"
    if [[ -e "$PYTHON" ]]; then
      windows_python="$(cygpath -w "$PYTHON")"
    else
      windows_python="$PYTHON"
    fi

    local script_and_args
    local windows_command
    script_and_args="src/${command#* src/}"
    windows_command="cd '$windows_project_root'; & '$windows_python' $script_and_args"

    powershell.exe -NoProfile -Command "Start-Process powershell -ArgumentList '-NoExit','-Command',\"$windows_command\""
  elif command -v gnome-terminal >/dev/null 2>&1; then
    gnome-terminal --title="$title" -- bash -lc "$command; echo; echo 'Pressione Enter para fechar...'; read -r"
  elif command -v konsole >/dev/null 2>&1; then
    konsole --new-tab --title "$title" -e bash -lc "$command; echo; echo 'Pressione Enter para fechar...'; read -r"
  elif command -v xterm >/dev/null 2>&1; then
    xterm -T "$title" -e bash -lc "$command; echo; echo 'Pressione Enter para fechar...'; read -r" &
  elif [[ "$UNAME" == "Darwin" ]]; then
    osascript <<EOF
tell application "Terminal"
  do script "$escaped_command"
end tell
EOF
  else
    echo "Nao encontrei um terminal grafico para abrir: $title"
    echo "Execute manualmente:"
    echo "cd '$PROJECT_ROOT' && $command"
  fi
}

echo "Starting Kafka..."
cd "$PROJECT_ROOT"
docker compose up -d

echo "Waiting for Kafka to become ready..."
kafka_ready=false
for _ in $(seq 1 30); do
  if MSYS_NO_PATHCONV=1 docker exec kafka-workshop /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then
    kafka_ready=true
    break
  fi

  sleep 2
done

if [[ "$kafka_ready" != "true" ]]; then
  echo "Kafka did not become ready in time. Check Docker with: docker compose logs kafka"
  exit 1
fi

echo "Creating workshop topics..."
"$PYTHON" src/setup_topics.py

echo "Opening workshop windows..."

open_terminal "Saga Payment Service" "cd \"$PROJECT_ROOT\" && \"$PYTHON\" src/saga_payment_service.py"
open_terminal "Saga Stock Service" "cd \"$PROJECT_ROOT\" && \"$PYTHON\" src/saga_stock_service.py"
open_terminal "Saga Compensation Service" "cd \"$PROJECT_ROOT\" && \"$PYTHON\" src/saga_compensation_service.py"
open_terminal "Kafka Monitor" "cd \"$PROJECT_ROOT\" && \"$PYTHON\" src/kafka_monitor_window.py --latest"
open_terminal "Shopping Cart" "cd \"$PROJECT_ROOT\" && \"$PYTHON\" src/cart_window.py"

echo "Done. Use the cart window to run the visual demo."
