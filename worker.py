#!/usr/bin/env python3
"""machine-worker: executor local de tarefas para o AI Agents Controller.

- Arquivo único, só biblioteca padrão (Python >= 3.8, Linux).
- Não é uma IA: apenas inicia o CLI oficial da IA autorizada na máquina.
- Conversa com o broker pela API HTTP do RabbitMQ (HTTPS, porta 443).
- Toda mensagem é assinada com HMAC-SHA256 (chave exclusiva da máquina).
- Versionado no repositório machine-worker. Não editar à mão nas máquinas.
"""
import base64
import hashlib
import hmac
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone

VERSION = "v0.1.0"
SCHEMA_VERSION = 1
EXIT_UPDATE = 42
MAX_PROMPT_CHARS = 32_000
OUTPUT_CHUNK_CHARS = 16_000
RESULT_TAIL_CHARS = 256_000
CONFIRM_UPDATE_AFTER_SECONDS = 120
SEEN_IDS_MAX = 20_000
SEEN_IDS_KEEP = 10_000

EVENTS_EXCHANGE = "agents.events"
TAG_RE = re.compile(r"v\d+\.\d+\.\d+")
COMMIT_RE = re.compile(r"[0-9a-f]{40}(?:[0-9a-f]{24})?")
PROJECT_NAME_RE = re.compile(r"[a-z0-9][a-z0-9-]{0,40}")
AGENTS = ("copilot", "claude", "antigravity", "echo")

DEFAULTS = {
    "poll_seconds": 3,
    "task_poll_seconds": 2,
    "heartbeat_seconds": 30,
    "max_timeout_seconds": 3600,
    "publish_retry_seconds": 1,
    "allow_remote_update": False,
    "projects_root": "~/workspace",
    "new_project_modes": ["READ_ONLY"],
    "projects": {},
    "profiles": {},
}


def log(msg):
    print(f"{datetime.now().isoformat(timespec='seconds')} {msg}", flush=True)


def utc_now():
    """UTC sem fração e com sufixo Z: permite comparar datas como texto."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class BrokerError(Exception):
    pass


class HttpBroker:
    """Transporte pela API HTTP de gerenciamento do RabbitMQ (CloudAMQP)."""

    def __init__(self, api_url, vhost, user, password, timeout=30):
        self.api = api_url.rstrip("/")
        self.vhost = urllib.parse.quote(vhost, safe="")
        token = base64.b64encode(f"{user}:{password}".encode()).decode()
        self.headers = {"Authorization": "Basic " + token, "Content-Type": "application/json"}
        self.timeout = timeout

    def _post(self, path, body):
        req = urllib.request.Request(self.api + path, data=json.dumps(body).encode(),
                                     headers=self.headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return json.loads(resp.read().decode() or "null")
        except (OSError, ValueError) as e:      # URLError, HTTPError, timeout, JSON inválido
            raise BrokerError(f"POST {path}: {e!r}") from e

    def get(self, queue):
        """Retira 1 mensagem da fila (entrega no máximo uma vez). Retorna o payload ou None."""
        q = urllib.parse.quote(queue, safe="")
        msgs = self._post(f"/queues/{self.vhost}/{q}/get",
                          {"count": 1, "ackmode": "ack_requeue_false", "encoding": "auto",
                           "truncate": 5_000_000})
        return msgs[0]["payload"] if msgs else None

    def publish(self, exchange, routing_key, payload):
        ex = urllib.parse.quote(exchange, safe="")
        resp = self._post(f"/exchanges/{self.vhost}/{ex}/publish",
                          {"properties": {"delivery_mode": 2, "content_type": "application/json"},
                           "routing_key": routing_key, "payload": payload,
                           "payload_encoding": "string"})
        return bool(resp and resp.get("routed"))


class Worker:
    def __init__(self, cfg, secrets, broker, base_dir, cfg_path=None):
        self.cfg = dict(DEFAULTS, **cfg)
        self.mid = self.cfg["machine_id"]
        self.agent = self.cfg["agent"]
        if self.agent not in AGENTS:
            raise ValueError(f"agente desconhecido: {self.agent}")
        self.key = bytes.fromhex(secrets["SIGNING_KEY"])
        if len(self.key) < 32:
            raise ValueError("SIGNING_KEY deve ter pelo menos 32 bytes (64 caracteres hex)")
        self.broker = broker
        self.base = base_dir
        self.cfg_path = cfg_path
        self.data = os.path.join(base_dir, "data")
        os.makedirs(self.data, exist_ok=True)
        self.prev_commit_path = os.path.join(self.data, "prev-commit")
        self.current_task_path = os.path.join(self.data, "current-task")
        self.seen_path = os.path.join(self.data, "seen-ids.txt")
        self.q_tasks = f"agents.tasks.{self.mid}"
        self.q_ctrl = f"agents.control.{self.mid}"
        self.started_at = time.monotonic()
        self.last_hb = None
        self.seen = self._load_seen()
        self.commit = self._head_commit()
        self.cli_version = self._detect_cli_version()

    # ---------------- assinatura ----------------
    def sign(self, text):
        return hmac.new(self.key, text.encode(), hashlib.sha256).hexdigest()

    def seal(self, message):
        body = json.dumps(message, ensure_ascii=False, separators=(",", ":"))
        return json.dumps({"body": body, "sig": self.sign(body)}, ensure_ascii=False)

    def unseal(self, payload):
        env = json.loads(payload)
        body, sig = env["body"], env["sig"]
        if not isinstance(body, str) or not isinstance(sig, str):
            raise ValueError("envelope malformado")
        if not hmac.compare_digest(self.sign(body), sig):
            raise ValueError("assinatura inválida")
        msg = json.loads(body)
        if not isinstance(msg, dict):
            raise ValueError("corpo não é objeto JSON")
        return msg

    # ---------------- idempotência ----------------
    def _load_seen(self):
        if not os.path.exists(self.seen_path):
            return set()
        with open(self.seen_path, encoding="utf-8") as f:
            return set(f.read().split())

    def _remember(self, message_id):
        self.seen.add(message_id)
        with open(self.seen_path, "a", encoding="utf-8") as f:
            f.write(message_id + "\n")
        if len(self.seen) > SEEN_IDS_MAX:
            with open(self.seen_path, encoding="utf-8") as f:
                keep = f.read().split()[-SEEN_IDS_KEEP:]
            with open(self.seen_path + ".tmp", "w", encoding="utf-8") as f:
                f.write("\n".join(keep) + "\n")
            os.replace(self.seen_path + ".tmp", self.seen_path)
            self.seen = set(keep)

    # ---------------- transporte ----------------
    def publish(self, kind, **fields):
        message = {"schemaVersion": SCHEMA_VERSION, "eventId": str(uuid.uuid4()),
                   "machineId": self.mid, "agent": self.agent, "workerVersion": VERSION,
                   "workerCommit": self.commit, "type": kind, "createdAt": utc_now()}
        message.update(fields)
        payload = self.seal(message)
        routing_key = "heartbeat" if kind == "HEARTBEAT" else "task.event"
        delay = self.cfg["publish_retry_seconds"]
        for attempt in range(1, 7):                   # tolera ~1 min de falha de rede
            try:
                routed = self.broker.publish(EVENTS_EXCHANGE, routing_key, payload)
                if not routed:
                    log(f"evento não roteado: {kind}")
                return routed
            except BrokerError as e:
                log(f"publicação falhou (tentativa {attempt}): {e}")
                if attempt < 6:
                    time.sleep(delay)
                    delay *= 2
        raise BrokerError(f"broker indisponível ao publicar {kind}")

    def receive(self, queue):
        payload = self.broker.get(queue)
        if payload is None:
            return None
        try:
            msg = self.unseal(payload)
            if msg.get("machineId") != self.mid:
                raise ValueError(f"destinada a outra máquina ({msg.get('machineId')})")
            expires = msg.get("expiresAt")
            if expires and expires < utc_now():
                raise ValueError("expirada")
            message_id = msg["messageId"]
            if not isinstance(message_id, str) or not message_id:
                raise ValueError("messageId inválido")
            if message_id in self.seen:
                raise ValueError("duplicada")
            self._remember(message_id)
            return msg
        except (ValueError, KeyError, TypeError) as e:
            log(f"mensagem descartada em {queue}: {e}")
            return None

    def heartbeat(self, busy, task_id=None, force=False):
        now = time.monotonic()
        if force or self.last_hb is None or now - self.last_hb >= self.cfg["heartbeat_seconds"]:
            self.last_hb = now
            return self.publish("HEARTBEAT", busy=busy, currentTaskId=task_id,
                                cliVersion=self.cli_version,
                                projects={name: p["allowed_modes"]
                                          for name, p in self.cfg["projects"].items()})
        return None

    # ---------------- adapters ----------------
    def build_command(self, task):
        tools = self.cfg["profiles"].get(task["mode"], [])
        cli = self.cfg.get("cli_path", "")
        prompt = task["prompt"]
        if self.agent == "copilot":        # VALIDAR flags na versão instalada (Fase 2)
            return [cli, "-p", prompt] + [arg for tool in tools for arg in ("--allow-tool", tool)]
        if self.agent == "claude":         # VALIDAR flags na versão instalada (Fase 3)
            return [cli, "-p", prompt, "--output-format", "stream-json", "--verbose",
                    "--allowedTools", ",".join(tools)]
        if self.agent == "antigravity":    # VALIDAR flags e restrição de ferramentas (Fase 3b)
            return [cli, "-p", prompt, "--output-format", "stream-json",
                    "--print-timeout", f"{self.task_timeout(task)}s"]
        # echo: simula um agente, sem IA (Fase 1)
        return [sys.executable, "-c", "import sys; print('echo:', sys.argv[1])", prompt]

    def final_result(self, text):
        if self.agent == "claude":          # stream-json: a última linha type=result traz a resposta
            for line in reversed(text.splitlines()):
                try:
                    obj = json.loads(line)
                except ValueError:
                    continue
                if isinstance(obj, dict) and obj.get("type") == "result":
                    return str(obj.get("result", ""))
        return text                          # copilot/antigravity: texto bruto até validar o formato

    def _detect_cli_version(self):
        if self.agent == "echo":
            return "echo"
        try:
            out = subprocess.run([self.cfg["cli_path"], "--version"], capture_output=True,
                                 text=True, timeout=30, stdin=subprocess.DEVNULL)
            return (out.stdout.strip() or out.stderr.strip())[:100]
        except (OSError, subprocess.SubprocessError, KeyError) as e:
            return f"indisponível: {e!r}"[:100]

    # ---------------- execução ----------------
    def task_timeout(self, task):
        try:
            requested = int(task.get("timeoutSeconds", 1800))
        except (TypeError, ValueError):
            requested = 1800
        return max(1, min(requested, self.cfg["max_timeout_seconds"]))

    def validate_task(self, task):
        if task.get("agent") != self.agent:
            return f"tarefa para o agente {task.get('agent')}, esta máquina usa {self.agent}"
        project = self.cfg["projects"].get(task.get("project"))
        if not project:
            return f"projeto não cadastrado nesta máquina: {task.get('project')}"
        if task.get("mode") not in project["allowed_modes"]:
            return f"modo {task.get('mode')} não permitido para o projeto {task.get('project')}"
        if task.get("mode") not in self.cfg["profiles"] and self.agent != "echo":
            return f"perfil {task.get('mode')} não configurado"
        prompt = task.get("prompt")
        if not isinstance(prompt, str) or not prompt.strip():
            return "prompt vazio"
        if len(prompt) > MAX_PROMPT_CHARS:
            return f"prompt maior que {MAX_PROMPT_CHARS} caracteres"
        if not os.path.isdir(os.path.realpath(os.path.expanduser(project["path"]))):
            return "diretório do projeto não existe nesta máquina"
        return None

    @staticmethod
    def kill_tree(proc):
        try:
            os.killpg(proc.pid, signal.SIGTERM)
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.wait()
        except ProcessLookupError:
            pass

    def run_task(self, task):
        """Executa uma tarefa. Retorna comandos de controle recebidos durante a execução."""
        task_id = task.get("taskId", "")
        seq = [0]
        deferred = []

        def event(kind, status, message="", **extra):
            seq[0] += 1
            self.publish(kind, taskId=task_id, seq=seq[0], status=status, message=message, **extra)

        error = self.validate_task(task)
        if error:
            event("FAILED", "FAILED", error)
            return deferred

        project = self.cfg["projects"][task["project"]]
        with open(self.current_task_path, "w", encoding="utf-8") as f:
            f.write(task_id)
        try:
            event("ACCEPTED", "ACCEPTED")
            timeout = self.task_timeout(task)
            env = {k: os.environ[k] for k in ("PATH", "HOME", "USER", "LANG") if k in os.environ}
            try:
                proc = subprocess.Popen(self.build_command(task),
                                        cwd=os.path.realpath(os.path.expanduser(project["path"])),
                                        env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                        stderr=subprocess.STDOUT, text=True, errors="replace",
                                        start_new_session=True)
            except OSError as e:
                event("FAILED", "FAILED", f"não foi possível iniciar o agente: {e!r}")
                return deferred
            event("STARTED", "RUNNING")
            outcome, tail = self._supervise(proc, task_id, timeout, event, deferred)
        finally:
            if os.path.exists(self.current_task_path):
                os.remove(self.current_task_path)

        rc = proc.returncode
        if outcome:
            event(outcome, outcome, exitCode=rc)
        elif rc == 0:
            event("COMPLETED", "COMPLETED", exitCode=0, result=self.final_result(tail))
        else:
            event("FAILED", "FAILED", f"exit code {rc}", exitCode=rc, result=tail[-OUTPUT_CHUNK_CHARS:])
        return deferred

    def _supervise(self, proc, task_id, timeout, event, deferred):
        lines, lock = [], threading.Lock()

        def reader():
            for line in proc.stdout:
                with lock:
                    lines.append(line)

        thread = threading.Thread(target=reader, daemon=True)
        thread.start()
        deadline = time.monotonic() + timeout
        outcome, tail = None, ""
        try:
            while True:
                time.sleep(self.cfg["task_poll_seconds"])
                with lock:
                    chunk = "".join(lines)
                    lines.clear()
                tail = (tail + chunk)[-RESULT_TAIL_CHARS:]
                for i in range(0, len(chunk), OUTPUT_CHUNK_CHARS):
                    event("OUTPUT", "RUNNING", chunk[i:i + OUTPUT_CHUNK_CHARS])
                if outcome or (proc.poll() is not None and not thread.is_alive()):
                    break
                self.heartbeat(True, task_id)
                try:
                    ctrl = self.receive(self.q_ctrl)
                except BrokerError as e:
                    log(f"falha ao consultar controle: {e}")
                    ctrl = None
                if ctrl and ctrl.get("action") == "CANCEL" and ctrl.get("taskId") == task_id:
                    outcome = "CANCELLED"
                elif ctrl:
                    deferred.append(ctrl)              # aplicado depois da tarefa
                if not outcome and time.monotonic() > deadline:
                    outcome = "TIMED_OUT"
                if outcome:
                    self.kill_tree(proc)               # mais uma volta para drenar a saída
        finally:
            if proc.poll() is None:
                self.kill_tree(proc)
            thread.join(timeout=5)
            if not thread.is_alive():
                proc.stdout.close()
        return outcome, tail

    # ---------------- controle ----------------
    def git(self, *args):
        env = dict(os.environ, GIT_TERMINAL_PROMPT="0")   # nunca esperar senha
        out = subprocess.run(["git", *args], cwd=self.base, env=env, capture_output=True,
                             text=True, timeout=120, stdin=subprocess.DEVNULL)
        if out.returncode != 0:
            raise subprocess.CalledProcessError(out.returncode, ["git", *args], out.stdout,
                                                out.stderr.strip()[:300])
        return out.stdout.strip()

    def _head_commit(self):
        try:
            return self.git("rev-parse", "HEAD")
        except (OSError, subprocess.SubprocessError):
            return "desconhecido"

    def update_worker(self, ctrl):
        if not self.cfg["allow_remote_update"]:
            log("update remoto desabilitado no config.json")
            return self.publish("UPDATE_REJECTED", message="allow_remote_update=false nesta máquina")
        tag, commit = ctrl.get("version", ""), ctrl.get("commit", "")
        if not isinstance(tag, str) or not TAG_RE.fullmatch(tag) \
                or not isinstance(commit, str) or not COMMIT_RE.fullmatch(commit):
            return self.publish("UPDATE_REJECTED", message="versão ou commit em formato inválido")
        try:
            self.git("fetch", "--quiet", "--tags", "--force", "origin")
            if self.git("rev-parse", f"refs/tags/{tag}^{{commit}}") != commit:
                return self.publish("UPDATE_REJECTED", message=f"{tag} não aponta para {commit}")
            if self.git("status", "--porcelain", "--untracked-files=no"):
                return self.publish("UPDATE_REJECTED",
                                    message="arquivos rastreados alterados localmente")
            compile(self.git("show", f"{commit}:worker.py"), "worker.py", "exec")
            current = self.git("rev-parse", "HEAD")
            with open(self.prev_commit_path, "w", encoding="utf-8") as f:
                f.write(current)
            self.git("checkout", "--quiet", "--detach", commit)
        except subprocess.CalledProcessError as e:
            return self.publish("UPDATE_REJECTED", message=f"{tag}: git falhou: {e.stderr}"[:500])
        except (OSError, subprocess.SubprocessError, SyntaxError) as e:
            return self.publish("UPDATE_REJECTED", message=f"{tag}: {e!r}"[:500])
        self.publish("WORKER_UPDATED", message=f"{VERSION} -> {tag}", newCommit=commit)
        raise SystemExit(EXIT_UPDATE)

    def create_project(self, ctrl):
        name = ctrl.get("name", "")
        if not isinstance(name, str) or not PROJECT_NAME_RE.fullmatch(name) \
                or name in self.cfg["projects"]:
            return self.publish("PROJECT_REJECTED", message=f"nome inválido ou já existente: {name}")
        root = os.path.realpath(os.path.expanduser(self.cfg["projects_root"]))
        path = os.path.join(root, name)
        if os.path.exists(path):
            return self.publish("PROJECT_REJECTED", message=f"diretório já existe: {name}")
        os.makedirs(path)
        if shutil.which("git"):
            subprocess.run(["git", "init", "-q"], cwd=path, check=False, stdin=subprocess.DEVNULL)
        self.cfg["projects"][name] = {"path": path,
                                      "allowed_modes": list(self.cfg["new_project_modes"])}
        self._save_projects()
        self.publish("PROJECT_CREATED", message=name)
        return self.heartbeat(False, force=True)

    def _save_projects(self):
        if not self.cfg_path:
            return
        with open(self.cfg_path, encoding="utf-8") as f:
            on_disk = json.load(f)
        on_disk["projects"] = self.cfg["projects"]
        with open(self.cfg_path + ".tmp", "w", encoding="utf-8") as f:
            json.dump(on_disk, f, indent=2, ensure_ascii=False)
        os.replace(self.cfg_path + ".tmp", self.cfg_path)

    def handle_control(self, ctrl):
        action = ctrl.get("action")
        if action == "UPDATE_WORKER":
            return self.update_worker(ctrl)
        if action == "CREATE_PROJECT":
            return self.create_project(ctrl)
        if action == "CANCEL":
            return None                               # nenhuma tarefa em execução
        log(f"ação de controle desconhecida: {action}")
        return None

    # ---------------- laço principal ----------------
    def recover(self):
        """Na inicialização: marca como falha a tarefa interrompida por reinício."""
        if os.path.exists(self.current_task_path):
            with open(self.current_task_path, encoding="utf-8") as f:
                task_id = f.read().strip()
            self.publish("FAILED", taskId=task_id, seq=999_999, status="FAILED",
                         message="worker_restarted")
            os.remove(self.current_task_path)

    def confirm_update_if_stable(self):
        if os.path.exists(self.prev_commit_path) \
                and time.monotonic() - self.started_at > CONFIRM_UPDATE_AFTER_SECONDS:
            os.remove(self.prev_commit_path)
            log("versão nova estável: update confirmado")

    def tick(self):
        """Uma volta do laço livre: heartbeat, controle, tarefa."""
        self.confirm_update_if_stable()
        self.heartbeat(False)
        ctrl = self.receive(self.q_ctrl)
        if ctrl:
            self.handle_control(ctrl)
        task = self.receive(self.q_tasks)
        if task:
            for ctrl in self.run_task(task):
                self.handle_control(ctrl)

    def run_forever(self):
        try:
            self.recover()
            self.heartbeat(False, force=True)
        except Exception as e:                        # broker fora não deve provocar rollback
            log(f"falha na inicialização: {e!r}")
        log(f"worker {VERSION} ({self.commit[:12]}) {self.mid}/{self.agent} iniciado")
        while True:
            try:
                self.tick()
            except Exception as e:
                log(f"erro: {e!r}")
                time.sleep(10)
                continue
            time.sleep(self.cfg["poll_seconds"])


def load_env_file(path):
    secrets = {}
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                secrets[key.strip()] = value.strip()
    return secrets


def main(argv):
    base = os.path.dirname(os.path.abspath(__file__))
    cfg_path = os.environ.get("MW_CONFIG", os.path.join(base, "config.json"))
    env_path = os.environ.get("MW_ENV_FILE", os.path.expanduser("~/.config/machine-worker/env"))
    with open(cfg_path, encoding="utf-8") as f:
        cfg = json.load(f)
    secrets = load_env_file(env_path)
    broker = HttpBroker(cfg["broker_api"], cfg["vhost"], cfg["broker_user"],
                        secrets["BROKER_PASSWORD"])
    worker = Worker(cfg, secrets, broker, base, cfg_path)
    if "--version" in argv:
        print(f"{VERSION} {worker.commit}")
        return 0
    if "--check" in argv:                             # usado pelo install.sh
        routed = worker.heartbeat(False, force=True)
        print("OK: heartbeat roteado" if routed else "ATENÇÃO: heartbeat não roteado (fila do "
              "Controller existe?)")
        return 0 if routed else 1
    worker.run_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
