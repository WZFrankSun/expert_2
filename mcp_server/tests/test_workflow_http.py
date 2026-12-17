import json
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread

from starlette.testclient import TestClient

from integrations.result_http import ResultHttpClient
from integrations.sp_http import SpHttpClient
from mcp_server.server import build_app
from mcp_server.settings import load_settings
from pricing.service import PricingService
from pricing.store import ExecutionStore
from pricing.workflow import PricingWorkflow, WorkflowPolicy
from pricing.workflow_store import PricingTask
from test_update import quote


class WorkflowHttpTest(unittest.TestCase):
    use_env = False

    def test_environment_starts_worker_on_persisted_task(self):
        self.use_env = True
        self.run_http_case()

    def test_http_200_business_failure_retries_only_the_saved_result(self):
        self.use_env = True
        self.run_http_case(strict=True)

    def test_background_task_verifies_via_http_and_retries_lost_delivery_receipt(self):
        self.run_http_case()

    def run_http_case(self, *, strict=False):
        submissions = []
        callbacks = []
        reads = []
        acknowledged = Event()

        class FakePlatform(BaseHTTPRequestHandler):
            def log_message(self, _format, *_args):
                pass

            def do_GET(self):
                if not self.path.startswith("/api/sp/listings/DEMO-SKU?"):
                    self.send_error(404)
                    return
                reads.append(self.path)
                price = "42.99" if submissions and len(reads) >= 3 else "49.99"
                self.reply({"body": quote(price)})

            def do_POST(self):
                payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                if self.path == "/api/sp/price":
                    submissions.append(payload)
                    self.reply({"status": "ACCEPTED", "submissionId": "mock-submission"})
                elif self.path == "/pricing-results":
                    callbacks.append((payload, self.headers.get("Authorization")))
                    if strict:
                        body = b'{"code":50001}' if len(callbacks) == 1 else b'{"code":0}'
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                        if len(callbacks) == 2:
                            acknowledged.set()
                        return
                    if len(callbacks) == 1:
                        return  # The receiving application saved the result but lost its reply.
                    self.send_response(204)
                    self.end_headers()
                    acknowledged.set()
                else:
                    self.send_error(404)

            def reply(self, body):
                payload = json.dumps({"code": 0, "data": body}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        server = self.enterContext(ThreadingHTTPServer(("127.0.0.1", 0), FakePlatform))
        receiver_thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        receiver_thread.start()
        self.addCleanup(receiver_thread.join, 3)
        self.addCleanup(server.shutdown)
        base_url = f"http://127.0.0.1:{server.server_port}"
        path = Path(self.enterContext(TemporaryDirectory())) / "simulated.sqlite3"
        env = {
            "SP_BASE_URL": base_url,
            "SP_API_KEY": "mock-catalog-key",
            "MCP_CLIENT_ID": "simulated-platform",
            "MCP_CLIENT_TOKEN": "mock-mcp-token",
            "MCP_DB_PATH": str(path),
            "MCP_ALLOWED_SHOPS": "H4-A1",
            "MCP_ALLOWED_MARKETPLACES": "FR",
            "MCP_READ_ENABLED": "true",
            "MCP_WRITE_ENABLED": "true",
        }
        settings = load_settings(env)
        pricing = PricingService(SpHttpClient(settings.sp_base_url, settings.sp_api_key), ExecutionStore(path))
        result_client = ResultHttpClient(f"{base_url}/pricing-results", token="mock-callback-token")
        workflow = PricingWorkflow(pricing, settings.access, result_client, policy=WorkflowPolicy(
            verification_delays=(0.01,), verification_attempts=2, verification_timeout=5.0,
            delivery_retry_delays=(0.01,),
        ))
        workflow.enqueue(PricingTask(
            request_id="simulated-task-1", shop="H4-A1", marketplace="FR", seller_sku="DEMO-SKU",
            approval_id="test-approval", operator_id="test-operator", new_price="42.99",
        ))
        if self.use_env:
            if strict:
                env.update(RESULT_SUCCESS_CODE="0", RESULT_RETRY_CODES="50001")
            settings = load_settings(env | {
                "WORKFLOW_ENABLED": "true", "RESULT_CALLBACK_ENABLED": "true",
                "RESULT_CALLBACK_URL": f"{base_url}/pricing-results", "RESULT_CALLBACK_TOKEN": "mock-callback-token",
                "VERIFY_DELAYS": "0.01", "VERIFY_MAX_ATTEMPTS": "2", "VERIFY_TIMEOUT_SECONDS": "5",
                "RESULT_RETRY_DELAYS": "0.01", "MCP_ENABLED": "false",
            })
            app = build_app(settings)
            self.assertFalse(app.routes)
        else:
            app = build_app(settings, workflow=workflow)
        with TestClient(app):
            self.assertTrue(acknowledged.wait(10.0), "The simulated platform did not acknowledge a result")

        state = workflow.get("simulated-task-1")
        self.assertEqual(state.delivery_status, "DELIVERED")
        self.assertEqual(state.delivery_attempts, 2)
        self.assertEqual(len(reads), 3)
        self.assertEqual(len(submissions), 1)
        self.assertEqual(submissions[0]["new_price"], 42.99)
        self.assertIs(submissions[0]["confirm"], True)
        self.assertEqual(callbacks, [(state.outcome, "Bearer mock-callback-token")] * 2)
        self.assertEqual(state.outcome["request_id"], "simulated-task-1")
        self.assertEqual(state.outcome["status"], "CONFIRMED")
        self.assertEqual(state.outcome["actual_price"], "42.99")
        self.assertEqual(state.outcome["actual_currency"], "EUR")
