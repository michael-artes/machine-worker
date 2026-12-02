"""Teste de integração contra um RabbitMQ real pela API HTTP.

Só roda se MW_IT_API estiver definida. Exemplo local:
  docker run -d --rm --name mw-rabbit -p 15672:15672 rabbitmq:3-management
  MW_IT_API=http://localhost:15672/api MW_IT_USER=guest MW_IT_PASSWORD=guest \
    python3 -m unittest tests.test_integration_http -v
"""
import base64
import json
import os
import shutil
import sys
import tempfile
import unittest
import urllib.parse
import urllib.request
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import worker as w  # noqa: E402

API = os.environ.get("MW_IT_API")
USER = os.environ.get("MW_IT_USER", "guest")
PASSWORD = os.environ.get("MW_IT_PASSWORD", "guest")
VHOST = os.environ.get("MW_IT_VHOST", "/")
MID = "machine-it"
KEY = "cd" * 32


def admin(method, path, body=None):
    token = base64.b64encode(f"{USER}:{PASSWORD}".encode()).decode()
    req = urllib.request.Request(API.rstrip("/") + path, method=method,
                                 data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Authorization": "Basic " + token,
                                          "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as r:
        raw = r.read().decode()
        return json.loads(raw) if raw else None


@unittest.skipUnless(API, "defina MW_IT_API para rodar contra um RabbitMQ real")
class HttpBrokerIntegration(unittest.TestCase):
    def setUp(self):
        vh = urllib.parse.quote(VHOST, safe="")
        self.vh = vh
        self.events_q = f"it.events.{uuid.uuid4().hex[:8]}"
        admin("PUT", f"/exchanges/{vh}/agents.events", {"type": "topic", "durable": True})
        for q in (f"agents.tasks.{MID}", f"agents.control.{MID}", self.events_q):
            admin("PUT", f"/queues/{vh}/{q}", {"durable": q != self.events_q,
                                              "auto_delete": False})
            admin("DELETE", f"/queues/{vh}/{q}/contents")
        for rk in ("task.event", "heartbeat"):
            admin("POST", f"/bindings/{vh}/e/agents.events/q/{self.events_q}",
                  {"routing_key": rk})
        self.tmp = tempfile.mkdtemp()
        os.makedirs(os.path.join(self.tmp, "proj"))
        cfg = {"machine_id": MID, "agent": "echo", "task_poll_seconds": 0.1,
               "projects": {"proj": {"path": os.path.join(self.tmp, "proj"),
                                     "allowed_modes": ["READ_ONLY"]}}}
        broker = w.HttpBroker(API, VHOST, USER, PASSWORD)
        self.worker = w.Worker(cfg, {"SIGNING_KEY": KEY}, broker, self.tmp)

    def tearDown(self):
        admin("DELETE", f"/queues/{self.vh}/{self.events_q}")
        shutil.rmtree(self.tmp, ignore_errors=True)

    def send(self, queue, message):
        routed = admin("POST", f"/exchanges/{self.vh}/amq.default/publish",
                       {"properties": {}, "routing_key": queue,
                        "payload": self.worker.seal(message), "payload_encoding": "string"})
        self.assertTrue(routed["routed"])

    def drain_events(self):
        msgs = admin("POST", f"/queues/{self.vh}/{self.events_q}/get",
                     {"count": 1000, "ackmode": "ack_requeue_false", "encoding": "auto"})
        return [self.worker.unseal(m["payload"]) for m in msgs]

    def test_round_trip(self):
        task_id = str(uuid.uuid4())
        self.send(f"agents.tasks.{MID}", {
            "schemaVersion": 1, "messageId": str(uuid.uuid4()), "taskId": task_id,
            "machineId": MID, "agent": "echo", "project": "proj", "mode": "READ_ONLY",
            "prompt": "integração", "timeoutSeconds": 30, "createdAt": w.utc_now()})
        self.worker.tick()
        events = self.drain_events()
        types = [e["type"] for e in events]
        self.assertEqual(types[0], "HEARTBEAT")
        task_events = [e for e in events if e.get("taskId") == task_id]
        self.assertEqual(task_events[-1]["type"], "COMPLETED")
        self.assertIn("echo: integração", task_events[-1]["result"])
        self.assertIsNone(self.worker.broker.get(f"agents.tasks.{MID}"))   # fila consumida

    def test_wrong_credentials_raise_broker_error(self):
        bad = w.HttpBroker(API, VHOST, USER, "senha-errada")
        with self.assertRaises(w.BrokerError):
            bad.get(f"agents.tasks.{MID}")


if __name__ == "__main__":
    unittest.main()
