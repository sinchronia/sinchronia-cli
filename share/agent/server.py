# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 Ververica GmbH
"""
sinc agent endpoint: lets AI agents read the current state of your Streamhouse.

It speaks the Model Context Protocol (MCP) over HTTP, the "Streamable HTTP"
transport, and answers every request with plain JSON. It has no dependencies
beyond the Python standard library.

Everything it offers is read-only: agents can list tables, look at their
columns, run SELECT queries and look single rows up. Queries go through
Flink's SQL gateway, the same way the sinc workbench does it.
"""
import datetime
import hashlib
import hmac
import json
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

VERSION = os.environ.get("SINC_VERSION", "dev")
GATEWAY = os.environ.get("SINC_GATEWAY", "http://sql-gateway:8083").rstrip("/")
FLINK = os.environ.get("SINC_FLINK", "http://jobmanager:8081").rstrip("/")
S3_KEY = os.environ.get("SINC_S3_KEY", "")
S3_SECRET = os.environ.get("SINC_S3_SECRET", "")
S3_ENDPOINT = os.environ.get("SINC_S3_ENDPOINT", "http://rustfs:9000").rstrip("/")
S3_BUCKET = os.environ.get("SINC_S3_BUCKET", "fluss")
S3_REGION = "us-east-1"
# All interfaces inside the container; the tests bind to loopback only.
HOST = os.environ.get("SINC_AGENT_HOST", "0.0.0.0")
PORT = int(os.environ.get("SINC_AGENT_PORT", "8000"))
# The port this machine reaches us on. A request must name it with localhost or
# 127.0.0.1 as its Host, or come from the workbench, which names our service.
PUBLIC_PORT = int(os.environ.get("SINC_PUBLIC_PORT") or PORT)
HOSTS = {"localhost:%d" % PUBLIC_PORT, "127.0.0.1:%d" % PUBLIC_PORT, "agent:%d" % PORT}
MAX_ROWS = 200
QUERY_SECONDS = 90

PROTOCOLS = ["2025-06-18", "2025-03-26", "2024-11-05"]
NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\$lake)?$")
READ_ONLY = re.compile(r"^\s*(SELECT|WITH|SHOW|DESCRIBE|DESC|EXPLAIN)\b", re.I)
# A statement that starts like a read can still carry a write later on
# (WITH ... DELETE, EXPLAIN INSERT ...). SHOW CREATE TABLE is the one read that
# names one of these words, so SHOW statements skip this check.
WRITES = re.compile(r"\b(INSERT|UPSERT|UPDATE|DELETE|MERGE|CREATE|DROP|ALTER|TRUNCATE|EXECUTE|CALL)\b", re.I)
QUOTED = re.compile(r"'(?:[^']|'')*'|`(?:[^`]|``)*`")

INSTRUCTIONS = (
    "This is a Streamhouse running on someone's laptop: Apache Flink for processing, Apache Fluss for "
    "streaming storage and an Apache Paimon lake. Its tables hold the current state of a business and "
    "change while you read. Start with streamhouse_status and list_tables. Use lookup to get one row by "
    "its key, and query for anything else. Add $lake to a table name to read only the part that is "
    "already in the lake. Everything here is read-only."
)

TOOLS = [
    {
        "name": "streamhouse_status",
        "title": "Streamhouse status",
        "description": "What is running right now: the Flink jobs, which demo is loaded and how much capacity is in use. Call this first.",
        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
        "annotations": {"readOnlyHint": True, "openWorldHint": False},
    },
    {
        "name": "list_tables",
        "title": "List tables",
        "description": "The tables in the Streamhouse catalog. Every table is live: its rows change as events arrive.",
        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
        "annotations": {"readOnlyHint": True, "openWorldHint": False},
    },
    {
        "name": "describe_table",
        "title": "Describe a table",
        "description": "The columns of one table, their types and which column is the key.",
        "inputSchema": {
            "type": "object",
            "properties": {"table": {"type": "string", "description": "Table name, for example datalake_enriched_orders"}},
            "required": ["table"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": True, "openWorldHint": False},
    },
    {
        "name": "lookup",
        "title": "Look one row up by its key",
        "description": "The current row for one key, the way an application would ask for it. Use describe_table to find the key column.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "table": {"type": "string", "description": "Table name"},
                "key_column": {"type": "string", "description": "The key column of that table"},
                "value": {"type": ["string", "number"], "description": "The key value to look up"},
            },
            "required": ["table", "key_column", "value"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": True, "openWorldHint": False},
    },
    {
        "name": "storage_usage",
        "title": "What is on object storage",
        "description": "How many files the Streamhouse keeps on object storage and how big they are: the lake files of every table (Apache Paimon) and the remote files of the live part (Apache Fluss).",
        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
        "annotations": {"readOnlyHint": True, "openWorldHint": False},
    },
    {
        "name": "query",
        "title": "Run a read-only SQL query",
        "description": (
            "Run one Flink SQL statement that only reads: SELECT, SHOW, DESCRIBE or EXPLAIN. It returns the rows as "
            "they are at this moment. Add $lake to a table name to read only what is already in the lake. Tables that "
            "are not tiered to the lake answer key lookups and LIMIT queries, not full scans. Put backticks around "
            "names that are SQL words."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "sql": {"type": "string", "description": "One SQL statement, without a trailing semicolon"},
                "max_rows": {"type": "integer", "description": "How many rows to return at most (default 50, limit 200)", "minimum": 1, "maximum": MAX_ROWS},
            },
            "required": ["sql"],
            "additionalProperties": False,
        },
        "annotations": {"readOnlyHint": True, "openWorldHint": False},
    },
]


class ToolError(Exception):
    """A problem the agent can understand and act on."""


# ------------------------------------------------------------ Flink SQL ----

class Gateway:
    def __init__(self):
        self.session = None
        self.lock = threading.Lock()

    def _call(self, method, path, body=None, timeout=20):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(GATEWAY + path, data=data, method=method, headers={"Content-Type": "application/json", "X-Sinc": "1"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as res:
                text = res.read().decode() or "{}"
                return json.loads(text)
        except urllib.error.HTTPError as err:
            text = err.read().decode(errors="replace")
            try:
                errors = json.loads(text).get("errors") or [text]
            except ValueError:
                errors = [text]
            raise GatewayError(err.code, errors)
        except (urllib.error.URLError, OSError) as err:
            raise ToolError("Flink SQL is not answering (%s). Is the Streamhouse running? In a terminal: sinc doctor" % err)

    def _run(self, statement, max_rows=None):
        """Run one statement. With max_rows, stop reading (and cancel) once there is one row more than that,
        which is enough to tell the caller the answer was truncated."""
        handle = self._call("POST", "/v1/sessions/%s/statements" % self.session, {"statement": statement})["operationHandle"]
        columns, rows, deadline = [], [], time.time() + QUERY_SECONDS
        uri = "/v1/sessions/%s/operations/%s/result/0" % (self.session, handle)
        while True:
            res = self._call("GET", uri)
            results = res.get("results") or {}
            if not columns and results.get("columns"):
                columns = [c["name"] for c in results["columns"]]
            for item in results.get("data") or []:
                rows.append(item.get("fields"))
            if res.get("resultType") == "EOS" or not res.get("nextResultUri"):
                return columns, rows
            if max_rows is not None and len(rows) > max_rows:
                self._cancel(handle)
                return columns, rows[:max_rows + 1]
            if time.time() > deadline:
                self._cancel(handle)
                raise ToolError("The query took longer than %d seconds and was stopped. Try a key lookup, a LIMIT, or the $lake part of the table." % QUERY_SECONDS)
            uri = res["nextResultUri"]
            time.sleep(0.3 if res.get("resultType") == "NOT_READY" else 0.05)

    def _cancel(self, handle):
        try:
            self._call("POST", "/v1/sessions/%s/operations/%s/cancel" % (self.session, handle))
        except Exception:  # noqa: BLE001 - best effort
            pass

    def _open(self):
        self.session = self._call("POST", "/v1/sessions", {"properties": {}})["sessionHandle"]
        self._run(
            "CREATE CATALOG fluss_catalog WITH ('type' = 'fluss', 'bootstrap.servers' = 'coordinator-server:9123', "
            "'paimon.s3.access-key' = '%s', 'paimon.s3.secret-key' = '%s')" % (S3_KEY, S3_SECRET)
        )
        self._run("USE CATALOG fluss_catalog")
        self._run("SET 'execution.runtime-mode' = 'batch'")

    def run(self, statement, max_rows=None):
        with self.lock:
            for attempt in (1, 2):
                try:
                    if not self.session:
                        self._open()
                    return self._run(statement, max_rows)
                except GatewayError as err:
                    lost = err.status == 404 or re.search(r"[Ss]ession .*(not exist|not found)|Can not find", err.text)
                    if attempt == 1 and lost:
                        self.session = None
                        continue
                    raise ToolError(err.short())


class GatewayError(Exception):
    def __init__(self, status, errors):
        super().__init__("gateway %s" % status)
        self.status = status
        self.text = "\n".join(str(e) for e in errors)

    def short(self):
        causes = [line.strip() for line in self.text.split("\n") if line.strip().startswith("Caused by: ")]
        if causes:
            line = re.sub(r"^Caused by: ", "", causes[-1])
            return re.sub(r"^[\w.$]+(Exception|Error): ", "", line)[:600]
        return (self.text.split("\n")[1] if self.text.count("\n") else self.text)[:600]


GW = Gateway()


def flink(path):
    try:
        with urllib.request.urlopen(FLINK + path, timeout=5) as res:
            return json.loads(res.read().decode())
    except (urllib.error.URLError, OSError, ValueError) as err:
        raise ToolError("Flink is not answering (%s). In a terminal: sinc doctor" % err)


# ------------------------------------------------------- object storage ----
# A minimal, read-only S3 client: it lists the bucket and adds up what is there.

def sign_v4(method, host, path, query, key, secret, now=None, region=S3_REGION):
    """Headers for one AWS Signature Version 4 request with an empty body."""
    now = now or datetime.datetime.now(datetime.timezone.utc)
    amz_date, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
    empty = hashlib.sha256(b"").hexdigest()
    canonical_query = "&".join("%s=%s" % (urllib.parse.quote(k, safe="-_.~"), urllib.parse.quote(str(v), safe="-_.~")) for k, v in sorted(query.items()))
    headers = {"host": host, "x-amz-content-sha256": empty, "x-amz-date": amz_date}
    signed = ";".join(sorted(headers))
    canonical = "\n".join([method, urllib.parse.quote(path, safe="/-_.~"), canonical_query, "".join("%s:%s\n" % (k, headers[k]) for k in sorted(headers)), signed, empty])
    scope = "%s/%s/s3/aws4_request" % (day, region)
    to_sign = "\n".join(["AWS4-HMAC-SHA256", amz_date, scope, hashlib.sha256(canonical.encode()).hexdigest()])

    def mac(k, msg):
        return hmac.new(k, msg.encode(), hashlib.sha256).digest()

    signing_key = mac(mac(mac(mac(("AWS4" + secret).encode(), day), region), "s3"), "aws4_request")
    signature = hmac.new(signing_key, to_sign.encode(), hashlib.sha256).hexdigest()
    headers["Authorization"] = "AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s" % (key, scope, signed, signature)
    return headers, canonical_query


def list_bucket(max_pages=20):
    """Every object in the bucket as (key, size). Stops after max_pages x 1000 objects."""
    host = urllib.parse.urlparse(S3_ENDPOINT).netloc
    path, token, objects, truncated = "/" + S3_BUCKET, None, [], False
    for _page in range(max_pages):
        query = {"list-type": "2", "max-keys": "1000"}
        if token:
            query["continuation-token"] = token
        headers, canonical_query = sign_v4("GET", host, path, query, S3_KEY, S3_SECRET)
        req = urllib.request.Request("%s%s?%s" % (S3_ENDPOINT, path, canonical_query), headers=headers)
        with urllib.request.urlopen(req, timeout=10) as res:
            root = ET.fromstring(res.read())
        token, more = None, False
        for node in root:
            tag = node.tag.split("}")[-1]
            if tag == "Contents":
                fields = {child.tag.split("}")[-1]: (child.text or "") for child in node}
                objects.append((fields.get("Key", ""), int(fields.get("Size") or 0)))
            elif tag == "IsTruncated":
                more = (node.text or "").strip().lower() == "true"
            elif tag == "NextContinuationToken":
                token = node.text
        if not more or not token:
            break
    else:
        truncated = True
    return objects, truncated


STORAGE_CACHE = {"at": 0.0, "value": None}


def storage_summary():
    if STORAGE_CACHE["value"] and time.time() - STORAGE_CACHE["at"] < 10:
        return STORAGE_CACHE["value"]
    try:
        objects, truncated = list_bucket()
    except (urllib.error.URLError, OSError, ET.ParseError) as err:
        raise ToolError("The object storage is not answering (%s)." % err)
    lake, groups = {}, {}
    live = {"objects": 0, "bytes": 0, "path": "s3://%s/remote-data" % S3_BUCKET}
    for key, size in objects:
        parts = key.split("/")
        if parts[0] == "paimon" and len(parts) >= 4 and parts[1].endswith(".db"):
            entry = lake.setdefault(parts[2], {"objects": 0, "bytes": 0, "path": "s3://%s/%s" % (S3_BUCKET, "/".join(parts[:3]))})
            entry["objects"] += 1
            entry["bytes"] += size
        elif parts[0] == "remote-data":
            live["objects"] += 1
            live["bytes"] += size
        group = groups.setdefault("/".join(parts[:3]), [0, 0])
        group[0] += 1
        group[1] += size
    top = sorted(groups.items(), key=lambda item: -item[1][1])[:30]
    value = {
        "bucket": S3_BUCKET,
        "objects": len(objects),
        "bytes": sum(size for _key, size in objects),
        "truncated": truncated,
        "lake": lake,
        "live": live,
        "groups": [{"path": "s3://%s/%s" % (S3_BUCKET, path), "objects": n, "bytes": size} for path, (n, size) in top],
    }
    STORAGE_CACHE.update(at=time.time(), value=value)
    return value


# ---------------------------------------------------------------- tools ----

def table_result(columns, rows, limit):
    return {"columns": columns, "rows": rows[:limit], "row_count": min(len(rows), limit), "truncated": len(rows) > limit}


def literal(value):
    if isinstance(value, bool):
        raise ToolError("The key value must be text or a number.")
    if isinstance(value, (int, float)):
        return str(value)
    text = str(value)
    if re.fullmatch(r"-?\d+(\.\d+)?", text):
        return text
    return "'" + text.replace("'", "''") + "'"


def need_name(value, what):
    if not isinstance(value, str) or not NAME.match(value):
        raise ToolError("%s must be a plain name made of letters, digits and underscores." % what)
    return value


def tool_status(_args):
    overview = flink("/overview")
    jobs = flink("/jobs/overview").get("jobs", [])
    running = sorted(j["name"] for j in jobs if j.get("state") == "RUNNING")
    demos = sorted({m.group(1) for m in (re.match(r"sinc-([a-z][a-z0-9]*)-", name) for name in running) if m})
    total, free = overview.get("slots-total", 0), overview.get("slots-available", 0)
    return {
        "running_demo": demos or None,
        "flink_jobs_running": running,
        "lake_tiering_running": any("tiering" in name.lower() for name in running),
        "flink_slots_in_use": "%d of %d" % (total - free, total),
        "note": "No demo is running, so the tables are not changing." if not demos else "Tables of the running demo change continuously.",
    }


def tool_list_tables(_args):
    _columns, rows = GW.run("SHOW TABLES")
    return {"tables": [r[0] for r in rows], "hint": "Add $lake to a name to read only the part that is already in the lake."}


def tool_describe(args):
    table = need_name(args.get("table"), "table").replace("$lake", "")
    columns, rows = GW.run("DESCRIBE `%s`" % table)
    index = {name: i for i, name in enumerate(columns)}
    out = []
    for r in rows:
        key = r[index["key"]] if "key" in index else None
        out.append({"name": r[index.get("name", 0)], "type": r[index.get("type", 1)], "key": bool(key and "PRI" in str(key))})
    return {"table": table, "columns": out}


def tool_lookup(args):
    table = need_name(args.get("table"), "table")
    column = need_name(args.get("key_column"), "key_column").replace("$lake", "")
    columns, rows = GW.run("SELECT * FROM `%s` WHERE `%s` = %s" % (table.replace("$lake", "") + ("$lake" if table.endswith("$lake") else ""), column, literal(args.get("value"))))
    if not rows:
        return {"found": False, "note": "No row has that key right now."}
    return {"found": True, "row": dict(zip(columns, rows[0]))}


def tool_query(args):
    sql = str(args.get("sql") or "").strip().rstrip(";").strip()
    if not sql:
        raise ToolError("Give me one SQL statement.")
    if ";" in re.sub(r"'(?:[^']|'')*'", "", sql):
        raise ToolError("One statement at a time, please.")
    if not READ_ONLY.match(sql) or (not re.match(r"\s*SHOW\b", sql, re.I) and WRITES.search(QUOTED.sub("", sql))):
        raise ToolError("This endpoint only reads. Use SELECT, SHOW, DESCRIBE or EXPLAIN.")
    try:
        limit = max(1, min(MAX_ROWS, int(args.get("max_rows") or 50)))
    except (TypeError, ValueError):
        limit = 50
    columns, rows = GW.run(sql, max_rows=limit)
    return table_result(columns, rows, limit)


def tool_storage(_args):
    return storage_summary()


HANDLERS = {
    "streamhouse_status": tool_status,
    "storage_usage": tool_storage,
    "list_tables": tool_list_tables,
    "describe_table": tool_describe,
    "lookup": tool_lookup,
    "query": tool_query,
}

CALLS = deque(maxlen=100)     # what agents asked for, shown in the workbench under Activity


def call_tool(name, args):
    started = time.time()
    entry = {"t": int(started), "tool": name, "args": args, "ok": True, "note": ""}
    try:
        if name not in HANDLERS:
            raise ToolError("There is no tool named %s." % name)
        result = HANDLERS[name](args if isinstance(args, dict) else {})
        if isinstance(result, dict) and "row_count" in result:
            entry["note"] = "%d rows" % result["row_count"]
        return {"content": [{"type": "text", "text": json.dumps(result, default=str)}], "isError": False}
    except ToolError as err:
        entry["ok"], entry["note"] = False, str(err)[:300]
        return {"content": [{"type": "text", "text": str(err)}], "isError": True}
    except Exception as err:  # noqa: BLE001 - an agent should get a message, not a dropped connection
        entry["ok"], entry["note"] = False, "internal error: %s" % err
        return {"content": [{"type": "text", "text": "Something went wrong inside the sinc agent endpoint: %s" % err}], "isError": True}
    finally:
        entry["ms"] = int((time.time() - started) * 1000)
        CALLS.appendleft(entry)


# ------------------------------------------------------------------ MCP ----

def handle(message):
    """Answer one JSON-RPC message. Returns None for notifications."""
    if not isinstance(message, dict) or message.get("jsonrpc") != "2.0":
        return {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Not a JSON-RPC 2.0 message"}}
    if "id" not in message or "method" not in message:
        return None                                   # a notification, or a response to us
    mid, method, params = message["id"], message["method"], message.get("params") or {}

    def ok(result):
        return {"jsonrpc": "2.0", "id": mid, "result": result}

    if method == "initialize":
        wanted = params.get("protocolVersion")
        return ok({
            "protocolVersion": wanted if wanted in PROTOCOLS else PROTOCOLS[0],
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": "sinc", "title": "sinc Streamhouse", "version": VERSION},
            "instructions": INSTRUCTIONS,
        })
    if method == "ping":
        return ok({})
    if method == "tools/list":
        return ok({"tools": TOOLS})
    if method == "tools/call":
        return ok(call_tool(params.get("name"), params.get("arguments") or {}))
    if method in ("resources/list", "prompts/list"):
        return ok({method.split("/")[0]: []})
    return {"jsonrpc": "2.0", "id": mid, "error": {"code": -32601, "message": "Method not found: %s" % method}}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "sinc-agent/" + VERSION

    def log_message(self, *_args):
        pass

    def _send(self, status, body=None, content_type="application/json"):
        data = b"" if body is None else (body if isinstance(body, bytes) else json.dumps(body).encode())
        self.send_response(status)
        if data:
            self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if data:
            self.wfile.write(data)

    def _host_ok(self):
        # A website that points its own name at 127.0.0.1 (DNS rebinding) sends that name as Host.
        return (self.headers.get("Host") or "").strip().lower() in HOSTS

    def _refuse(self):
        """Refuses a request from another website. Returns True when it did."""
        if self._host_ok() and self._origin_ok():
            return False
        self.close_connection = True      # the body, if any, stays unread
        if not self._host_ok():
            self._send(421, {"error": "This endpoint only answers at localhost:%d." % PUBLIC_PORT})
            return True
        self._send(403, {"error": "This endpoint only answers requests from this machine."})
        return True

    def _origin_ok(self):
        # Browsers send an Origin header. Only pages served from this machine may talk to us,
        # which keeps other websites from reaching the endpoint through the user's browser.
        origin = self.headers.get("Origin")
        if not origin:
            return True
        return bool(re.match(r"^https?://(localhost|127\.0\.0\.1|\[::1\])(:\d+)?$", origin))

    def do_GET(self):
        if self._refuse():
            return None
        path = self.path.split("?")[0].rstrip("/")
        if path == "/health":
            return self._send(200, {"ok": True, "version": VERSION, "tools": [t["name"] for t in TOOLS]})
        if path == "/calls":
            return self._send(200, list(CALLS))
        if path == "/storage":
            try:
                return self._send(200, storage_summary())
            except ToolError as err:
                return self._send(502, {"error": str(err)})
        if path == "/mcp":
            self.send_response(405)
            self.send_header("Allow", "POST")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return None
        return self._send(404, {"error": "not found"})

    def do_DELETE(self):
        if self._refuse():
            return None
        return self._send(405)

    def do_POST(self):
        if self._refuse():
            return None
        if self.path.split("?")[0].rstrip("/") != "/mcp":
            return self._send(404, {"error": "not found"})
        try:
            length = int(self.headers.get("Content-Length") or 0)
            message = json.loads(self.rfile.read(length).decode() or "null")
        except (ValueError, UnicodeDecodeError):
            return self._send(400, {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}})
        if isinstance(message, list):
            answers = [a for a in (handle(m) for m in message) if a is not None]
            return self._send(200, answers) if answers else self._send(202)
        answer = handle(message)
        return self._send(202) if answer is None else self._send(200, answer)


if __name__ == "__main__":
    print("sinc agent endpoint %s listening on port %d (MCP at /mcp)" % (VERSION, PORT), flush=True)
    ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()
