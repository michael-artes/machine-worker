"""Testes do worker.py. Só biblioteca padrão: python3 -m unittest discover -s tests -v"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import worker as w  # noqa: E402

KEY = "ab" * 32


class FakeBroker:
    def __init__(self):
        self.queues = {}
        self.published = []
        self.fail_publish = 0

    def put(self, queue, payload):
        self.queues.setdefault(queue, []).append(payload)

    def get(self, queue):
        q = self.queues.get(queue) or []
        return q.pop(0) if q else None

    def publish(self, exchange, routing_key, payload):
        if self.fail_publish:
            self.fail_publish -= 1
            raise w.BrokerError("simulado")
        self.published.append((exchange, routing_key, payload))
        return True

    def events(self, worker, kind=None):
        out = [worker.unseal(p) for _, _, p in self.published]
        return [e for e in out if kind is None or e["type"] == kind]


def git(cwd, *args):
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True,
                          text=True).stdout.strip()


class Base(unittest.TestCase):
    agent = "echo"

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.project = os.path.join(self.tmp, "proj")
        os.makedirs(self.project)
        self.broker = FakeBroker()
        self.worker = self.make_worker(self.tmp)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def make_worker(self, base, **overrides):
        cfg = {
            "machine_id": "machine-t", "agent": self.agent, "cli_path": "/bin/true",
            "task_poll_seconds": 0.05, "publish_retry_seconds": 0.01,
            "allow_remote_update": True, "projects_root": os.path.join(self.tmp, "ws"),
            "new_project_modes": ["READ_ONLY"],
            "projects": {"proj": {"path": self.project, "allowed_modes": ["READ_ONLY", "EDIT"]}},
            "profiles": {"READ_ONLY": ["Read"], "EDIT": ["Read", "Edit"]},
        }
        cfg.update(overrides)
        cfg_path = os.path.join(base, "config.json")
        with open(cfg_path, "w") as f:
            json.dump(cfg, f)
        return w.Worker(cfg, {"SIGNING_KEY": KEY}, self.broker, base, cfg_path)

    def message(self, **fields):
        m = {"schemaVersion": 1, "messageId": str(uuid.uuid4()), "machineId": "machine-t",
             "createdAt": w.utc_now()}
        m.update(fields)
        return m

    def task(self, **fields):
        t = self.message(taskId=str(uuid.uuid4()), agent=self.agent, project="proj",
                         mode="READ_ONLY", prompt="olá", timeoutSeconds=30)
        t.update(fields)
        return t

    def send_task(self, **fields):
        t = self.task(**fields)
        self.broker.put(self.worker.q_tasks, self.worker.seal(t))
        return t

    def types(self):
        return [e["type"] for e in self.broker.events(self.worker) if e["type"] != "HEARTBEAT"]


class SignatureAndValidation(Base):
    def test_seal_unseal_roundtrip(self):
        m = self.message(x="ç")
        self.assertEqual(self.worker.unseal(self.worker.seal(m)), m)

    def test_invalid_signature_is_discarded(self):
        env = json.loads(self.worker.seal(self.task()))
        env["sig"] = "0" * 64
        self.broker.put(self.worker.q_tasks, json.dumps(env))
        self.assertIsNone(self.worker.receive(self.worker.q_tasks))

    def test_tampered_body_is_discarded(self):
        env = json.loads(self.worker.seal(self.task()))
        env["body"] = env["body"].replace("READ_ONLY", "EDIT")
        self.broker.put(self.worker.q_tasks, json.dumps(env))
        self.assertIsNone(self.worker.receive(self.worker.q_tasks))

    def test_garbage_payload_is_discarded(self):
        self.broker.put(self.worker.q_tasks, "não é json")
        self.assertIsNone(self.worker.receive(self.worker.q_tasks))

    def test_other_machine_is_discarded(self):
        self.broker.put(self.worker.q_tasks, self.worker.seal(self.task(machineId="machine-x")))
        self.assertIsNone(self.worker.receive(self.worker.q_tasks))

    def test_expired_is_discarded(self):
        self.broker.put(self.worker.q_tasks,
                        self.worker.seal(self.task(expiresAt="2000-01-01T00:00:00Z")))
        self.assertIsNone(self.worker.receive(self.worker.q_tasks))

    def test_duplicate_is_discarded_even_after_restart(self):
        t = self.task()
        self.broker.put(self.worker.q_tasks, self.worker.seal(t))
        self.broker.put(self.worker.q_tasks, self.worker.seal(t))
        self.assertIsNotNone(self.worker.receive(self.worker.q_tasks))
        restarted = self.make_worker(self.tmp)
        self.assertIsNone(restarted.receive(self.worker.q_tasks))

    def test_short_key_rejected(self):
        with self.assertRaises(ValueError):
            w.Worker({"machine_id": "m", "agent": "echo"}, {"SIGNING_KEY": "ab"}, self.broker,
                     self.tmp)

    def test_events_are_signed(self):
        self.worker.heartbeat(False, force=True)
        _, rk, payload = self.broker.published[0]
        self.assertEqual(rk, "heartbeat")
        hb = self.worker.unseal(payload)
        self.assertEqual(hb["machineId"], "machine-t")
        self.assertEqual(hb["projects"], {"proj": ["READ_ONLY", "EDIT"]})

    def test_publish_retries_then_succeeds(self):
        self.broker.fail_publish = 2
        self.assertTrue(self.worker.publish("HEARTBEAT"))


class TaskExecution(Base):
    def test_echo_task_completes(self):
        t = self.send_task(prompt="olá mundo")
        self.worker.tick()
        events = [e for e in self.broker.events(self.worker) if e.get("taskId") == t["taskId"]]
        self.assertEqual([e["type"] for e in events if e["type"] != "OUTPUT"],
                         ["ACCEPTED", "STARTED", "COMPLETED"])
        self.assertIn("echo: olá mundo", events[-1]["result"])
        self.assertEqual([e["seq"] for e in events], list(range(1, len(events) + 1)))
        self.assertFalse(os.path.exists(self.worker.current_task_path))

    def test_rejections(self):
        cases = [
            dict(project="outro"),
            dict(mode="EDIT_AND_TEST"),
            dict(agent="claude"),
            dict(prompt="x" * (w.MAX_PROMPT_CHARS + 1)),
            dict(prompt="   "),
        ]
        for fields in cases:
            with self.subTest(**{k: str(v)[:20] for k, v in fields.items()}):
                self.broker.published.clear()
                self.send_task(**fields)
                self.worker.tick()
                self.assertEqual(self.types(), ["FAILED"])

    def test_missing_project_dir_rejected(self):
        shutil.rmtree(self.project)
        self.send_task()
        self.worker.tick()
        self.assertEqual(self.types(), ["FAILED"])

    def slow(self, seconds):
        return lambda task: [sys.executable, "-c",
                             f"import time; print('início', flush=True); time.sleep({seconds})"]

    def test_cancel_kills_process(self):
        self.worker.build_command = self.slow(30)
        t = self.task()
        self.broker.put(self.worker.q_ctrl, self.worker.seal(
            self.message(action="CANCEL", taskId=t["taskId"])))
        started = time.monotonic()
        self.worker.run_task(t)
        self.assertLess(time.monotonic() - started, 10)
        self.assertEqual(self.types()[-1], "CANCELLED")

    def test_timeout(self):
        self.worker.build_command = self.slow(30)
        self.send_task(timeoutSeconds=1)
        self.worker.tick()
        self.assertEqual(self.types()[-1], "TIMED_OUT")

    def test_nonzero_exit_fails(self):
        self.worker.build_command = lambda task: [sys.executable, "-c", "import sys; sys.exit(3)"]
        self.send_task()
        self.worker.tick()
        last = self.broker.events(self.worker)[-1]
        self.assertEqual((last["type"], last["exitCode"]), ("FAILED", 3))

    def test_missing_cli_fails(self):
        self.worker.build_command = lambda task: ["/nao/existe"]
        self.send_task()
        self.worker.tick()
        self.assertEqual(self.types()[-1], "FAILED")

    def test_large_output_is_chunked(self):
        self.worker.build_command = lambda task: [sys.executable, "-c", "print('x' * 40000)"]
        self.send_task()
        self.worker.tick()
        outputs = self.broker.events(self.worker, "OUTPUT")
        self.assertGreaterEqual(len(outputs), 3)
        self.assertTrue(all(len(o["message"]) <= w.OUTPUT_CHUNK_CHARS for o in outputs))

    def test_control_during_task_is_deferred(self):
        self.worker.build_command = self.slow(0.5)
        self.broker.put(self.worker.q_ctrl, self.worker.seal(
            self.message(action="CREATE_PROJECT", name="depois")))
        deferred = self.worker.run_task(self.task())
        self.assertEqual([c["action"] for c in deferred], ["CREATE_PROJECT"])
        self.assertNotIn("PROJECT_CREATED", self.types())
        self.assertEqual(self.types()[-1], "COMPLETED")

    def test_restart_marks_interrupted_task(self):
        with open(self.worker.current_task_path, "w") as f:
            f.write("t-1")
        self.worker.recover()
        failed = self.broker.events(self.worker, "FAILED")[0]
        self.assertEqual((failed["taskId"], failed["message"]), ("t-1", "worker_restarted"))
        self.assertFalse(os.path.exists(self.worker.current_task_path))


class Adapters(Base):
    def test_commands(self):
        t = {"prompt": "p", "mode": "EDIT", "timeoutSeconds": 99999}
        self.worker.agent = "claude"
        self.assertEqual(self.worker.build_command(t),
                         ["/bin/true", "-p", "p", "--output-format", "stream-json", "--verbose",
                          "--allowedTools", "Read,Edit"])
        self.worker.agent = "copilot"
        self.assertEqual(self.worker.build_command(t),
                         ["/bin/true", "-p", "p", "--allow-tool", "Read", "--allow-tool", "Edit"])
        self.worker.agent = "antigravity"
        self.assertEqual(self.worker.build_command(t)[-2:], ["--print-timeout", "3600s"])

    def test_claude_result_extraction(self):
        self.worker.agent = "claude"
        stream = "\n".join([json.dumps({"type": "assistant"}), "lixo",
                            json.dumps({"type": "result", "result": "resposta final"})])
        self.assertEqual(self.worker.final_result(stream), "resposta final")
        self.assertEqual(self.worker.final_result("só texto"), "só texto")


class Projects(Base):
    def test_create_project(self):
        self.broker.put(self.worker.q_ctrl, self.worker.seal(
            self.message(action="CREATE_PROJECT", name="novo-servico")))
        self.worker.tick()
        path = os.path.join(self.tmp, "ws", "novo-servico")
        self.assertTrue(os.path.isdir(os.path.join(path, ".git")))
        with open(os.path.join(self.tmp, "config.json")) as f:
            saved = json.load(f)
        self.assertEqual(saved["projects"]["novo-servico"]["allowed_modes"], ["READ_ONLY"])

    def test_invalid_project_names(self):
        for name in ["../x", "Maiuscula", "", "proj", "a" * 50]:
            with self.subTest(name=name):
                self.broker.published.clear()
                self.worker.handle_control({"action": "CREATE_PROJECT", "name": name})
                self.assertEqual(self.types(), ["PROJECT_REJECTED"])


WORKER_V1 = "print('v1')\n"


class Update(Base):
    """Repositório de origem + clone, como nas máquinas."""

    def setUp(self):
        super().setUp()
        self.origin = os.path.join(self.tmp, "origin")
        self.clone = os.path.join(self.tmp, "clone")
        os.makedirs(self.origin)
        git(self.origin, "init", "-q")
        git(self.origin, "config", "user.email", "t@t")
        git(self.origin, "config", "user.name", "t")
        with open(os.path.join(self.origin, ".gitignore"), "w") as f:
            f.write("config.json\ndata/\n")
        self.v1 = self.commit_tag(WORKER_V1, "v0.1.0")
        git(self.tmp, "clone", "-q", self.origin, self.clone)
        git(self.clone, "checkout", "-q", "--detach", "v0.1.0")
        self.worker = self.make_worker(self.clone)

    def commit_tag(self, source, tag):
        with open(os.path.join(self.origin, "worker.py"), "w") as f:
            f.write(source)
        git(self.origin, "add", "-A")
        git(self.origin, "commit", "-q", "-m", tag)
        git(self.origin, "tag", tag)
        return git(self.origin, "rev-parse", "HEAD")

    def update(self, version, commit):
        self.worker.handle_control({"action": "UPDATE_WORKER", "version": version,
                                    "commit": commit})

    def head(self):
        return git(self.clone, "rev-parse", "HEAD")

    def test_update_applies_and_exits_42(self):
        v2 = self.commit_tag("print('v2')\n", "v0.2.0")
        with self.assertRaises(SystemExit) as ctx:
            self.update("v0.2.0", v2)
        self.assertEqual(ctx.exception.code, w.EXIT_UPDATE)
        self.assertEqual(self.head(), v2)
        with open(self.worker.prev_commit_path) as f:
            self.assertEqual(f.read(), self.v1)
        self.assertEqual(self.types(), ["WORKER_UPDATED"])

    def test_commit_mismatch_rejected(self):
        self.commit_tag("print('v2')\n", "v0.2.0")
        self.update("v0.2.0", self.v1)
        self.assertEqual(self.types(), ["UPDATE_REJECTED"])
        self.assertEqual(self.head(), self.v1)

    def test_syntax_error_rejected(self):
        v2 = self.commit_tag("def quebrado(:\n", "v0.2.0")
        self.update("v0.2.0", v2)
        self.assertEqual(self.types(), ["UPDATE_REJECTED"])
        self.assertEqual(self.head(), self.v1)

    def test_local_changes_rejected(self):
        v2 = self.commit_tag("print('v2')\n", "v0.2.0")
        with open(os.path.join(self.clone, "worker.py"), "a") as f:
            f.write("# editado à mão\n")
        self.update("v0.2.0", v2)
        self.assertEqual(self.types(), ["UPDATE_REJECTED"])

    def test_bad_formats_rejected(self):
        for version, commit in [("latest", self.v1), ("v0.1.0", "abc"), ("v0.1.0; rm", self.v1)]:
            with self.subTest(version=version, commit=commit):
                self.broker.published.clear()
                self.update(version, commit)
                self.assertEqual(self.types(), ["UPDATE_REJECTED"])

    def test_unknown_tag_rejected(self):
        self.update("v9.9.9", self.v1)
        self.assertEqual(self.types(), ["UPDATE_REJECTED"])

    def test_remote_update_disabled(self):
        v2 = self.commit_tag("print('v2')\n", "v0.2.0")
        self.worker.cfg["allow_remote_update"] = False
        self.update("v0.2.0", v2)
        self.assertEqual(self.types(), ["UPDATE_REJECTED"])
        self.assertEqual(self.head(), self.v1)

    def run_sh(self):
        shutil.copy(os.path.join(ROOT, "run.sh"), self.clone)
        return subprocess.run(["bash", os.path.join(self.clone, "run.sh")],
                              env=dict(os.environ, MW_RUN_ONCE="1"), timeout=60).returncode

    def test_run_sh_rolls_back_broken_version(self):
        v2 = self.commit_tag("import sys\nsys.exit(1)\n", "v0.2.0")
        with self.assertRaises(SystemExit):
            self.update("v0.2.0", v2)
        self.assertEqual(self.run_sh(), 1)
        self.assertEqual(self.head(), self.v1)
        self.assertFalse(os.path.exists(self.worker.prev_commit_path))

    def test_run_sh_keeps_version_on_update_exit(self):
        v2 = self.commit_tag("import sys\nsys.exit(42)\n", "v0.2.0")
        with self.assertRaises(SystemExit):
            self.update("v0.2.0", v2)
        self.assertEqual(self.run_sh(), 42)
        self.assertEqual(self.head(), v2)

    def test_update_confirmed_after_stable_period(self):
        with open(self.worker.prev_commit_path, "w") as f:
            f.write(self.v1)
        self.worker.started_at -= w.CONFIRM_UPDATE_AFTER_SECONDS + 1
        self.worker.confirm_update_if_stable()
        self.assertFalse(os.path.exists(self.worker.prev_commit_path))


if __name__ == "__main__":
    unittest.main()
