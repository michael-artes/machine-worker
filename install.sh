#!/usr/bin/env bash
# Instala o machine-worker nesta máquina.
# Uso (dentro do clone, já no commit da tag desejada):  ./install.sh
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
ENV_DIR="$HOME/.config/machine-worker"
ENV_FILE="$ENV_DIR/env"
CFG="$DIR/config.json"

say()  { printf '\n\033[1m%s\033[0m\n' "$*"; }
fail() { printf '\nERRO: %s\n' "$*" >&2; exit 1; }
ask()  { local prompt="$1" default="${2:-}" answer; read -rp "$prompt${default:+ [$default]}: " answer; echo "${answer:-$default}"; }

say "1/7 Verificando pré-requisitos"
command -v python3 >/dev/null || fail "python3 não encontrado"
python3 -c 'import sys; sys.exit(0 if sys.version_info >= (3, 8) else 1)' || fail "Python >= 3.8 necessário"
command -v git >/dev/null || fail "git não encontrado"
git -C "$DIR" rev-parse HEAD >/dev/null 2>&1 || fail "$DIR não é um clone Git do machine-worker"
echo "python3 $(python3 -c 'import platform; print(platform.python_version())'), $(git --version)"

say "2/7 Identificação da máquina"
MACHINE_ID="$(ask 'machine-id (ex.: machine-a)')"
[[ "$MACHINE_ID" =~ ^[a-z0-9][a-z0-9-]{0,40}$ ]] || fail "machine-id inválido (use a-z, 0-9 e -)"
AGENT="$(ask 'agente (copilot | claude | antigravity | echo)')"
case "$AGENT" in
  copilot)     CLI_NAME=copilot ;;
  claude)      CLI_NAME=claude ;;
  antigravity) CLI_NAME=agy ;;
  echo)        CLI_NAME="" ;;
  *) fail "agente inválido: $AGENT" ;;
esac
CLI_PATH=""
if [ -n "$CLI_NAME" ]; then
  CLI_PATH="$(ask "caminho do CLI $CLI_NAME" "$(command -v "$CLI_NAME" || true)")"
  [ -x "$CLI_PATH" ] || fail "CLI não encontrado ou sem permissão de execução: $CLI_PATH"
  echo "versão: $("$CLI_PATH" --version 2>&1 | head -1)"
  echo "Lembre-se: o CLI deve estar logado com a conta da empresa, neste mesmo usuário ($USER)."
fi

say "3/7 Broker (dados exibidos na Máquina C ao cadastrar a máquina)"
BROKER_API="$(ask 'URL da API HTTP (ex.: https://<host>.cloudamqp.com/api)')"
VHOST="$(ask 'vhost')"
BROKER_USER="$(ask 'usuário do broker' "worker-$MACHINE_ID")"

say "4/7 Projetos locais (deixe o nome vazio para terminar)"
PROJECTS_FILE="$(mktemp)"
trap 'rm -f "$PROJECTS_FILE"' EXIT
while true; do
  NAME="$(ask 'nome do projeto')"
  [ -z "$NAME" ] && break
  [[ "$NAME" =~ ^[a-z0-9][a-z0-9-]{0,40}$ ]] || { echo "nome inválido"; continue; }
  PPATH="$(ask "  caminho de $NAME")"
  [ -d "$PPATH" ] || { echo "  diretório não existe: $PPATH"; continue; }
  MODES="$(ask '  modos permitidos (READ_ONLY,EDIT,EDIT_AND_TEST)' 'READ_ONLY')"
  printf '%s\t%s\t%s\n' "$NAME" "$(cd "$PPATH" && pwd -P)" "$MODES" >> "$PROJECTS_FILE"
done
ALLOW_UPDATE="$(ask 'permitir atualização remota autorizada pela Máquina C? (s/n)' 's')"

MW_AGENT="$AGENT" MW_MACHINE_ID="$MACHINE_ID" MW_CLI_PATH="$CLI_PATH" MW_BROKER_API="$BROKER_API" \
MW_VHOST="$VHOST" MW_BROKER_USER="$BROKER_USER" MW_ALLOW_UPDATE="$ALLOW_UPDATE" \
python3 - "$CFG" "$PROJECTS_FILE" <<'PY'
import json, os, sys
cfg_path, projects_file = sys.argv[1], sys.argv[2]
E = os.environ
agent = E["MW_AGENT"]
# Perfis iniciais por agente. VALIDAR a sintaxe na versão instalada do CLI (docs/adapters.md).
profiles = {
    "claude": {
        "READ_ONLY": ["Read", "Grep", "Glob"],
        "EDIT": ["Read", "Grep", "Glob", "Edit", "Write", "Bash(git status:*)", "Bash(git diff:*)"],
        "EDIT_AND_TEST": ["Read", "Grep", "Glob", "Edit", "Write", "Bash(git status:*)",
                          "Bash(git diff:*)", "Bash(mvn test:*)"],
    },
    "copilot": {
        "READ_ONLY": [],
        "EDIT": ["write", "shell(git status)", "shell(git diff)"],
        "EDIT_AND_TEST": ["write", "shell(git status)", "shell(git diff)", "shell(mvn test)"],
    },
    "antigravity": {"READ_ONLY": [], "EDIT": [], "EDIT_AND_TEST": []},
    "echo": {"READ_ONLY": [], "EDIT": [], "EDIT_AND_TEST": []},
}[agent]
projects = {}
for line in open(projects_file, encoding="utf-8"):
    name, path, modes = line.rstrip("\n").split("\t")
    projects[name] = {"path": path,
                      "allowed_modes": [m.strip() for m in modes.split(",") if m.strip() in profiles]}
cfg = {
    "machine_id": E["MW_MACHINE_ID"], "agent": agent, "cli_path": E["MW_CLI_PATH"],
    "broker_api": E["MW_BROKER_API"], "vhost": E["MW_VHOST"], "broker_user": E["MW_BROKER_USER"],
    "poll_seconds": 3, "task_poll_seconds": 2, "heartbeat_seconds": 30,
    "max_timeout_seconds": 3600, "allow_remote_update": E["MW_ALLOW_UPDATE"].lower().startswith("s"),
    "projects_root": "~/workspace", "new_project_modes": ["READ_ONLY", "EDIT"],
    "projects": projects, "profiles": profiles,
}
with open(cfg_path, "w", encoding="utf-8") as f:
    json.dump(cfg, f, indent=2, ensure_ascii=False)
print(f"config.json gravado com {len(projects)} projeto(s)")
PY

say "5/7 Segredos (exibidos uma única vez na Máquina C)"
read -rsp 'senha do broker: ' BROKER_PASSWORD; echo
read -rsp 'chave de assinatura (64 caracteres hex): ' SIGNING_KEY; echo
[[ "$SIGNING_KEY" =~ ^[0-9a-fA-F]{64,}$ ]] || fail "chave de assinatura inválida"
mkdir -p "$ENV_DIR"
( umask 077; printf 'BROKER_PASSWORD=%s\nSIGNING_KEY=%s\n' "$BROKER_PASSWORD" "$SIGNING_KEY" > "$ENV_FILE" )
chmod 600 "$ENV_FILE"
unset BROKER_PASSWORD SIGNING_KEY
mkdir -p "$DIR/data" "$DIR/logs"

say "6/7 Testando acesso ao GitHub sem senha (necessário para updates)"
if GIT_TERMINAL_PROMPT=0 timeout 60 git -C "$DIR" fetch --quiet --tags origin; then
  echo "OK"
else
  echo "ATENÇÃO: git fetch falhou. Configure uma deploy key (somente leitura) ou credential helper."
  echo "Sem isso, a atualização remota será rejeitada pelo worker."
fi

say "7/7 Testando o broker e instalando o serviço"
python3 "$DIR/worker.py" --check || echo "Verifique URL, vhost, usuário, senha e se a máquina foi cadastrada na Máquina C."

if command -v systemctl >/dev/null && systemctl --user show-environment >/dev/null 2>&1; then
  mkdir -p "$HOME/.config/systemd/user"
  sed "s#%h/machine-worker#$DIR#" "$DIR/machine-worker.service" > "$HOME/.config/systemd/user/machine-worker.service"
  systemctl --user daemon-reload
  systemctl --user enable --now machine-worker.service
  echo "Serviço instalado: systemctl --user status machine-worker"
  if ! loginctl show-user "$USER" -p Linger 2>/dev/null | grep -q yes; then
    echo "Para o worker rodar sem sessão aberta (após reboot), peça autorização e rode:"
    echo "  loginctl enable-linger $USER"
  fi
else
  echo "systemd --user indisponível. Inicie manualmente:"
  echo "  nohup $DIR/run.sh >/dev/null 2>&1 &"
  echo "e, para iniciar no boot, adicione ao crontab (crontab -e):"
  echo "  @reboot $DIR/run.sh >/dev/null 2>&1"
fi

say "Instalação concluída. Logs: $DIR/logs/worker.log"
