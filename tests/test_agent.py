# SPDX-License-Identifier: Apache-2.0
"""Tests for the agent endpoint (share/agent/server.py) against a small stand-in for Flink.

The stand-in answers like Flink's SQL gateway, Flink's REST API and the S3
server, on one local port. The agent runs as its own process, as in sinc.
All tests share that agent and that stand-in, so a test only checks what
changed after it started (the statements it sent, the queries it cancelled).

    python3 -m unittest -v tests.test_agent
"""
import http.client
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# Everything here talks to 127.0.0.1: a proxy from your own settings must not get in between.
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
PROXY_SETTINGS = {"http_proxy", "https_proxy", "all_proxy", "no_proxy"}


class FakeFlink(BaseHTTPRequestHandler):
    """Remembers the statements it gets in server.seen and the cancelled operations in server.cancelled."""

    def log_message(self, *_):
        pass

    def _json(self, obj, status=200):
        data = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        seen = self.server.seen
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0)).decode()
        if self.path == "/v1/sessions":
            return self._json({"sessionHandle": "s"})
        if self.path.endswith("/cancel"):
            self.server.cancelled.append(self.path.split("/operations/")[1].split("/")[0])
            return self._json({})
        statement = json.loads(body)["statement"]
        seen.append(statement)
        if "missing_table" in statement:
            return self._json({"errors": ["Internal server error.", "x\nCaused by: org.apache.flink.table.api.ValidationException: Object 'missing_table' not found"]}, 500)
        return self._json({"operationHandle": str(len(seen) - 1)})

    def do_GET(self):
        if self.path.startswith("/fluss?"):          # the bucket listing, as an S3 server would answer it
            if not (self.headers.get("Authorization") or "").startswith("AWS4-HMAC-SHA256 Credential=key/"):
                self.send_response(403)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return None
            keys = [("paimon/fluss.db/revenue_by_nation/bucket-0/data-1.parquet", 1000), ("paimon/fluss.db/revenue_by_nation/snapshot/snapshot-1", 24),
                    ("paimon/fluss.db/orders/bucket-0/data-1.parquet", 500), ("remote-data/log/fluss/orders-1/0/a.log", 4096)]
            xml = '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated>' + "".join("<Contents><Key>%s</Key><Size>%d</Size></Contents>" % k for k in keys) + "</ListBucketResult>"
            data = xml.encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/xml")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return None
        if self.path == "/overview":
            return self._json({"slots-total": 10, "slots-available": 7})
        if self.path == "/jobs/overview":
            return self._json({"jobs": [{"name": "sinc-orders-main", "state": "RUNNING"}, {"name": "sinc-web2-main", "state": "RUNNING"}, {"name": "Fluss Lake Tiering Service", "state": "RUNNING"}]})
        statement = self.server.seen[int(self.path.split("/operations/")[1].split("/")[0])]

        def col(*names):
            return [{"name": n} for n in names]

        def row(*fields):
            return {"kind": "INSERT", "fields": list(fields)}

        if statement.startswith("SELECT * FROM big"):    # a result that never ends, one page at a time
            return self._json({"resultType": "PAYLOAD", "nextResultUri": self.path, "results": {"columns": col("n"), "data": [row(1), row(2), row(3)]}})
        if statement.startswith("SHOW TABLES"):
            return self._json({"resultType": "EOS", "results": {"columns": col("table name"), "data": [row("orders"), row("revenue_by_nation")]}})
        if statement.startswith("DESCRIBE"):
            return self._json({"resultType": "EOS", "results": {"columns": col("name", "type", "null", "key"), "data": [row("nation_name", "STRING", False, "PRI(nation_name)"), row("revenue", "DECIMAL(38, 2)", True, None)]}})
        if statement.startswith("SELECT"):
            return self._json({"resultType": "EOS", "results": {"columns": col("nation_name", "revenue"), "data": [row("JAPAN", "10.50"), row("INDIA", "7.25"), row("CHINA", "3.00")]}})
        return self._json({"resultType": "EOS", "results": {"columns": col("result"), "data": [row("OK")]}})


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class AgentEndpoint(unittest.TestCase):
    """The MCP endpoint and the workbench's own routes. All tests share one agent and one stand-in."""

    @classmethod
    def setUpClass(cls):
        fake = cls.fake = ThreadingHTTPServer(("127.0.0.1", 0), FakeFlink)
        fake.seen, fake.cancelled = [], []
        threading.Thread(target=fake.serve_forever, daemon=True).start()
        cls.addClassCleanup(fake.server_close)
        cls.addClassCleanup(fake.shutdown)
        base = "http://127.0.0.1:%d" % fake.server_address[1]
        # Settings from your own shell, such as SINC_AGENT_PORT or a proxy, must not change the results.
        env = {k: v for k, v in os.environ.items() if not k.startswith("SINC_") and k.lower() not in PROXY_SETTINGS}
        env.update(SINC_GATEWAY=base, SINC_FLINK=base, SINC_S3_ENDPOINT=base, SINC_S3_KEY="key", SINC_S3_SECRET="secret",
                   SINC_AGENT_HOST="127.0.0.1", SINC_VERSION="test")
        stderr = tempfile.TemporaryFile(mode="w+")
        cls.addClassCleanup(stderr.close)
        for _attempt in range(3):     # another program can take the free port before the agent does: try another
            port = free_port()
            server = subprocess.Popen([sys.executable, os.path.join(ROOT, "share", "agent", "server.py")],
                                      env=dict(env, SINC_AGENT_PORT=str(port)), stdout=subprocess.DEVNULL, stderr=stderr)
            cls.url = "http://127.0.0.1:%d" % port
            if cls.wait_for_agent(server):
                cls.addClassCleanup(server.wait, 10)
                cls.addClassCleanup(server.terminate)
                return
            server.kill()
            server.wait(10)
        stderr.seek(0)
        raise RuntimeError("The agent endpoint did not start. What it printed:\n" + stderr.read())

    @classmethod
    def wait_for_agent(cls, server):
        for _ in range(100):
            try:
                OPENER.open(cls.url + "/health", timeout=1).close()
                return True
            except OSError:
                if server.poll() is not None:
                    return False
                time.sleep(0.1)
        return False

    @property
    def seen(self):
        return self.fake.seen

    def rpc(self, method, params=None, headers=None, rid=1):
        body = {"jsonrpc": "2.0", "method": method, "params": params or {}}
        if rid is not None:
            body["id"] = rid
        req = urllib.request.Request(self.url + "/mcp", data=json.dumps(body).encode(), method="POST",
                                     headers=dict({"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}, **(headers or {})))
        try:
            with OPENER.open(req, timeout=10) as res:
                text = res.read().decode()
                return res.status, (json.loads(text) if text else None)
        except urllib.error.HTTPError as err:
            err.close()
            return err.code, None

    def tool(self, name, args):
        _status, answer = self.rpc("tools/call", {"name": name, "arguments": args})
        result = answer["result"]
        return result["isError"], result["content"][0]["text"]

    def get(self, path):
        with OPENER.open(self.url + path, timeout=5) as res:
            return json.loads(res.read().decode())

    def assertTool(self, name, args):
        """Calls a tool that must work, and returns its answer as JSON."""
        err, text = self.tool(name, args)
        self.assertFalse(err, text)
        return json.loads(text)

    # The protocol

    def test_initialize_answers_with_the_requested_protocol_version(self):
        status, answer = self.rpc("initialize", {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}})
        self.assertEqual(status, 200)
        self.assertEqual(answer["result"]["protocolVersion"], "2025-06-18")
        self.assertEqual(answer["result"]["serverInfo"]["name"], "sinc")

    def test_an_unknown_protocol_version_gets_the_newest_one_we_speak(self):
        _s, answer = self.rpc("initialize", {"protocolVersion": "1999-01-01"})
        self.assertEqual(answer["result"]["protocolVersion"], "2025-06-18")

    def test_a_notification_is_accepted_with_202_and_no_body(self):
        self.assertEqual(self.rpc("notifications/initialized", rid=None), (202, None))

    def test_six_read_only_tools_are_offered(self):
        _s, answer = self.rpc("tools/list")
        tools = answer["result"]["tools"]
        self.assertEqual([t["name"] for t in tools], ["streamhouse_status", "list_tables", "describe_table", "lookup", "storage_usage", "query"])
        self.assertTrue(all(t["annotations"]["readOnlyHint"] for t in tools))

    def test_an_unknown_tool_is_an_error_not_a_crash(self):
        err, _text = self.tool("no_such_tool", {})
        self.assertTrue(err)

    def test_an_unknown_method_gets_a_json_rpc_error(self):
        _s, answer = self.rpc("no/such/method")
        self.assertEqual(answer["error"]["code"], -32601)

    def test_a_request_from_another_website_is_refused(self):
        status, _a = self.rpc("tools/list", headers={"Origin": "https://example.com"})
        self.assertEqual(status, 403)

    def test_a_request_from_this_machine_is_answered(self):
        status, _a = self.rpc("tools/list", headers={"Origin": "http://localhost:8090"})
        self.assertEqual(status, 200)

    def raw(self, method, path, headers, body=None):
        """Sends a request with exactly these headers, Host included, and returns the status."""
        port = int(self.url.rsplit(":", 1)[1])
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        try:
            conn.request(method, path, body=body, headers=headers)
            res = conn.getresponse()
            res.read()
            return res.status
        finally:
            conn.close()

    def test_a_request_for_another_host_name_is_refused_with_421(self):
        # DNS rebinding: a website points its own name at 127.0.0.1 and sends that name as Host.
        port = self.url.rsplit(":", 1)[1]
        body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
        post = {"Content-Type": "application/json", "Content-Length": str(len(body))}
        for host in ("evil.example:" + port, "evil.example", "localhost", "localhost:1", ""):
            for method, path, data, extra in (("GET", "/calls", None, {}), ("GET", "/storage", None, {}),
                                              ("GET", "/health", None, {}), ("POST", "/mcp", body, post),
                                              ("DELETE", "/mcp", None, {})):
                self.assertEqual(self.raw(method, path, dict(extra, Host=host), data), 421, (host, method, path))

    def test_a_request_for_this_machines_host_names_is_answered(self):
        port = self.url.rsplit(":", 1)[1]
        for host in ("localhost:" + port, "127.0.0.1:" + port, "LOCALHOST:" + port, "agent:" + port):
            self.assertEqual(self.raw("GET", "/calls", {"Host": host}), 200, host)

    def test_reading_from_another_website_is_refused(self):
        port = self.url.rsplit(":", 1)[1]
        for path in ("/calls", "/storage", "/health"):
            self.assertEqual(self.raw("GET", path, {"Host": "localhost:" + port, "Origin": "https://example.com"}), 403, path)

    def test_get_on_the_endpoint_says_405(self):
        with self.assertRaises(urllib.error.HTTPError) as caught:
            OPENER.open(self.url + "/mcp", timeout=5)
        caught.exception.close()
        self.assertEqual(caught.exception.code, 405)

    def test_calls_are_remembered_for_the_activity_view(self):
        self.tool("streamhouse_status", {})
        self.tool("no_such_tool", {})
        calls = self.get("/calls")
        self.assertGreaterEqual(len(calls), 2)
        self.assertEqual(calls[0]["tool"], "no_such_tool")   # the newest first
        self.assertIs(calls[0]["ok"], False)
        self.assertEqual(calls[1]["tool"], "streamhouse_status")
        self.assertIs(calls[1]["ok"], True)

    # The tools

    def test_storage_usage_adds_up_the_lake_files_per_table(self):
        usage = self.assertTool("storage_usage", {})
        self.assertEqual(usage["lake"]["revenue_by_nation"], {"objects": 2, "bytes": 1024, "path": "s3://fluss/paimon/fluss.db/revenue_by_nation"})

    def test_storage_usage_separates_the_live_data_of_fluss(self):
        usage = self.assertTool("storage_usage", {})
        self.assertEqual((usage["live"]["objects"], usage["live"]["bytes"], usage["objects"]), (1, 4096, 4))

    def test_the_workbench_can_read_the_same_numbers(self):
        self.assertEqual(self.get("/storage")["bytes"], 5620)

    def test_status_names_the_running_demos_digits_included(self):
        status = self.assertTool("streamhouse_status", {})
        self.assertEqual(status["running_demo"], ["orders", "web2"])
        self.assertEqual(status["flink_slots_in_use"], "3 of 10")

    def test_list_tables_returns_the_catalog(self):
        self.assertEqual(self.assertTool("list_tables", {})["tables"], ["orders", "revenue_by_nation"])

    def test_describe_table_marks_the_key_column(self):
        columns = self.assertTool("describe_table", {"table": "revenue_by_nation"})["columns"]
        self.assertEqual(columns[0], {"name": "nation_name", "type": "STRING", "key": True})

    def test_lookup_returns_one_row_and_escapes_quotes(self):
        before = len(self.seen)
        answer = self.assertTool("lookup", {"table": "revenue_by_nation", "key_column": "nation_name", "value": "O'Brien"})
        self.assertEqual(answer["row"]["nation_name"], "JAPAN")
        sent = self.seen[before:]
        self.assertTrue(any(s.endswith("= 'O''Brien'") for s in sent), sent)

    def test_lookup_refuses_a_table_name_that_is_not_a_plain_name(self):
        before = len(self.seen)
        err, _text = self.tool("lookup", {"table": "orders; DROP TABLE x", "key_column": "a", "value": 1})
        self.assertTrue(err)
        self.assertEqual(len(self.seen), before)

    def test_query_limits_the_rows_it_returns(self):
        answer = self.assertTool("query", {"sql": "SELECT * FROM revenue_by_nation;", "max_rows": 2})
        self.assertEqual(answer["row_count"], 2)
        self.assertIs(answer["truncated"], True)

    def test_the_session_is_opened_in_the_fluss_catalog_in_batch_mode(self):
        self.assertTool("list_tables", {})     # so a session exists, whichever test runs first
        self.assertTrue(any(s.startswith("USE CATALOG fluss_catalog") for s in self.seen), self.seen)
        self.assertTrue(any("'batch'" in s for s in self.seen), self.seen)

    def test_query_stops_reading_and_cancels_once_it_has_enough_rows(self):
        before, cancelled_before = len(self.seen), len(self.fake.cancelled)
        started = time.time()
        answer = self.assertTool("query", {"sql": "SELECT * FROM big", "max_rows": 2})
        self.assertEqual(answer["row_count"], 2)
        self.assertIs(answer["truncated"], True)
        operation = str(before + self.seen[before:].index("SELECT * FROM big"))
        self.assertEqual(self.fake.cancelled[cancelled_before:], [operation])
        self.assertLess(time.time() - started, 5)

    def test_query_refuses_anything_that_writes(self):
        for sql in ("DROP TABLE orders", "INSERT INTO orders VALUES (1)", "SELECT 1; DROP TABLE orders",
                    "WITH x AS (SELECT 1) DELETE FROM orders", "EXPLAIN INSERT INTO orders SELECT * FROM orders"):
            with self.subTest(sql=sql):
                before = len(self.seen)
                err, _text = self.tool("query", {"sql": sql})
                self.assertTrue(err)
                self.assertEqual(len(self.seen), before)

    def test_query_allows_write_words_that_are_only_text_or_names(self):
        for sql in ("SELECT * FROM orders WHERE note = 'DELETE me'", "SELECT `update` FROM orders", "SHOW CREATE TABLE orders"):
            with self.subTest(sql=sql):
                before = len(self.seen)
                err, text = self.tool("query", {"sql": sql})
                self.assertFalse(err, text)
                self.assertIn(sql, self.seen[before:])

    def test_a_flink_error_reaches_the_agent_in_plain_words(self):
        self.assertEqual(self.tool("query", {"sql": "SELECT * FROM missing_table"}), (True, "Object 'missing_table' not found"))


if __name__ == "__main__":
    unittest.main()
