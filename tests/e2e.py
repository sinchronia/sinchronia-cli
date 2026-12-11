# SPDX-License-Identifier: Apache-2.0
"""The end-to-end test: sinc on real Docker, with real Flink, Fluss and Paimon.

    make e2e                                    # the orders demo
    make e2e DEMOS=all                          # every demo
    SINC_E2E_DEMOS="cdc fraud" python3 -m unittest -v tests.e2e

It starts the Streamhouse with "sinc up --demo". 3 tests cover sinc itself,
whatever the demos:
  - the Kafka connector: an Apache Kafka broker (tests/kafka.compose.yml)
    joins sinc's Compose project and network, gets a topic with known
    messages, and "sinc connect kafka" must bring every message into a table
    and then into the lake. That runs the pinned flink-sql-connector-kafka
    jar against the pinned Flink.
  - the freshness dial: the workbench's ALTER TABLE statement, with each
    value the dial offers, on a table that already tiers. SHOW CREATE TABLE
    must show the new value, and new rows must still reach the lake. The
    commit timing itself is not checked: shared runners are too uneven.
  - what a website can reach: requests the way a browser would send them,
    on the workbench port and the Flink dashboard port. Another Host gets
    421, nothing can upload or submit a Flink job, PATCH without X-Sinc and
    a cross-site GET that stops a job are refused, framing is refused and no
    CORS header lets another website read the answers. It only reads and is refused, so it makes no tables.
Each test removes the lake tables it made, so no test depends on another
or on their order. That matters because of how tiering works: the tiering
job takes one due lake table per poll and keeps visiting every lake table,
also the tables of stopped demos, so every lake table adds to the wait of
the next new one. So:
  - the Kafka and freshness tests remove their tables, connector and broker;
  - the demo test stops each demo after its lake check but keeps its
    tables, like a user who tries the demos one after another. Then it
    makes one more lake table and checks that it reaches the lake within
    NEW_TABLE_LIMIT (60) seconds, with every chosen demo's tables there.
    With "all", that is every demo. At the end it drops the tables it made,
    found by comparing SHOW TABLES before and after. The orders tables from
    "sinc up --demo" are there from the start, so they stay.
    No demo runs at the end; "sinc doctor" passes with or without one.

For each demo, it starts the demo
and runs the first batch cell of its notebook the way the workbench does:
through the web UI's nginx (/api/sql) to the SQL gateway. Every demo's first
batch cell counts the rows of its main table in the lake
(SELECT COUNT(*) ... FROM <table>$lake), so the cell runs again until the
count is above zero. That proves the workbench path to Flink SQL works and
that tiering moved rows into Paimon. Each demo is a subtest, so one broken
demo does not hide the others.

At the end, after every test, "sinc doctor" must pass, so no test may leave
a failing job behind. It runs in the class cleanup, not as a test, so no
test depends on the order. Then "sinc down" removes everything.

Settings, all optional:
    SINC                   the sinc to test (default: dist/sinc; run "make build")
    SINC_E2E_DEMOS         "all", or demo names (default: orders)
    SINC_E2E_HOME          its SINC_HOME (default: ~/.sinc-e2e, wiped first). Keep it
                           under your home folder: Colima shares only that with Docker.
    SINC_E2E_LAKE_TIMEOUT  seconds to wait for rows in the lake, per demo or table (default: 180)
    SINC_E2E_KEEP          1 leaves the Streamhouse running afterwards

Python standard library only. This module is not named test_*.py on purpose:
plain test discovery must never start Docker.
"""
import http.client
import json
import os
import re
import shutil
import subprocess
import sys
import time
import unittest
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SINC = os.environ.get("SINC") or os.path.join(ROOT, "dist", "sinc")
HOME = os.environ.get("SINC_E2E_HOME") or os.path.expanduser("~/.sinc-e2e")
LAKE_TIMEOUT = int(os.environ.get("SINC_E2E_LAKE_TIMEOUT") or 180)
# A new lake table, with every chosen demo's tables kept, reaches the lake within this many
# seconds after CREATE TABLE. Its 30-second freshness is the floor.
NEW_TABLE_LIMIT = 60
KEEP = os.environ.get("SINC_E2E_KEEP") == "1"
PROJECT = "sinc"   # sinc's Compose project name is fixed
# A real broker for "sinc connect kafka", in sinc's Compose project. See the file.
KAFKA_COMPOSE = os.path.join(ROOT, "tests", "kafka.compose.yml")
KAFKA_MESSAGES = 200


def say(message):
    print(message, file=sys.stderr, flush=True)


def all_demos():
    return sorted(d for d in os.listdir(os.path.join(ROOT, "share", "demos"))
                  if os.path.isdir(os.path.join(ROOT, "share", "demos", d)))


def chosen_demos():
    words = (os.environ.get("SINC_E2E_DEMOS") or "orders").split()
    if words == ["all"]:
        return all_demos()
    unknown = [w for w in words if w not in all_demos()]
    if unknown:
        raise ValueError(f"Unknown demo(s): {' '.join(unknown)}. Demos: {' '.join(all_demos())}")
    return list(dict.fromkeys(words))


def freshness_dial():
    """The X-ray's freshness dial, from the JSON block in the installed web UI: the values
    its buttons set and the statement each one runs. Read from SINC_HOME, so the test runs
    the dial of the sinc under test, not of this checkout."""
    with open(os.path.join(HOME, "ui", "index.html")) as f:
        ui = f.read()
    block = re.search(r'<script type="application/json" id="freshness-dial">(.*?)</script>', ui, re.S)
    if not block:
        raise AssertionError("The web UI has no freshness-dial block. See share/ui/index.html.")
    dial = json.loads(block.group(1))
    return dial["sql"], [value for _, value in dial["options"]]


def seconds(duration):
    """'10s', '2min' or '1h' in seconds, as Fluss reads table.datalake.freshness."""
    number, unit = re.fullmatch(r"(\d+)\s*(s|min|h)?", duration).groups()
    return int(number) * {"s": 1, None: 1, "min": 60, "h": 3600}[unit]


def sinc(*args, check=True, quiet=False):
    """Run sinc against the test's SINC_HOME. Its output goes to the console unless quiet."""
    env = dict(os.environ, SINC_HOME=HOME, NO_COLOR="1")
    out = subprocess.DEVNULL if quiet else None
    result = subprocess.run([SINC, *args], env=env, stdout=out, stderr=out, stdin=subprocess.DEVNULL)
    if check and result.returncode != 0:
        raise AssertionError(f"sinc {' '.join(args)} failed with exit {result.returncode}. Logs: {HOME}/logs")
    return result.returncode


def docker(*args):
    return subprocess.run(["docker", *args], capture_output=True, text=True)


def compose(*args, files=()):
    """docker compose on sinc's project, with sinc's file and any extra ones."""
    paths = [os.path.join(HOME, "docker-compose.yml"), *files]
    return docker("compose", "-p", PROJECT, "--project-directory", HOME, *[a for p in paths for a in ("-f", p)], *args)


class Gateway:
    """A Flink SQL gateway session through the web UI's nginx, as the workbench opens one."""

    def __init__(self, ui_port):
        self.base = f"http://localhost:{ui_port}/api/sql"
        self.session = None

    def call(self, method, path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, method=method, data=data,
                                     headers={"Content-Type": "application/json", "X-Sinc": "1"})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                return json.loads(r.read() or b"{}")
        except urllib.error.HTTPError as e:
            text = e.read().decode(errors="replace")
            try:
                errors = json.loads(text).get("errors") or [text]
            except ValueError:
                errors = [text]
            # The gateway sends the Java stack trace; its first lines say what went wrong.
            raise AssertionError(f"{method} {path} answered {e.code}:\n" + "\n".join(str(x)[:2000] for x in errors)) from None

    def open(self, s3_key, s3_secret):
        self.session = self.call("POST", "/v1/sessions", {"properties": {}})["sessionHandle"]
        deadline = time.time() + 60
        self.run("CREATE CATALOG fluss_catalog WITH ('type' = 'fluss', 'bootstrap.servers' = 'coordinator-server:9123', "
                 f"'paimon.s3.access-key' = '{s3_key}', 'paimon.s3.secret-key' = '{s3_secret}')", deadline)
        self.run("USE CATALOG fluss_catalog", deadline)
        self.run("SET 'execution.runtime-mode' = 'batch'", deadline)

    def run(self, statement, deadline):
        """Run one statement and return its rows. Gives up, and cancels it, at the deadline."""
        handle = self.call("POST", f"/v1/sessions/{self.session}/statements", {"statement": statement})["operationHandle"]
        uri, rows = f"/v1/sessions/{self.session}/operations/{handle}/result/0", []
        while True:
            res = self.call("GET", uri)
            rows += [d["fields"] for d in (res.get("results") or {}).get("data") or []]
            if res.get("resultType") == "EOS" or not res.get("nextResultUri"):
                return rows
            if time.time() > deadline:
                try:
                    self.call("POST", f"/v1/sessions/{self.session}/operations/{handle}/cancel")
                except AssertionError:
                    pass
                raise TimeoutError(f"no answer before the deadline: {statement[:80]}")
            if res.get("resultType") == "NOT_READY":
                time.sleep(0.3)
            uri = res["nextResultUri"]


class EndToEnd(unittest.TestCase):
    summary = []
    up = False   # set once "sinc up" worked: the class cleanup then runs "sinc doctor"

    @classmethod
    def setUpClass(cls):
        cls.demos = chosen_demos()
        if not os.access(SINC, os.X_OK):
            raise unittest.SkipTest(f"No sinc at {SINC}. Run: make build")
        if docker("info").returncode != 0:
            raise RuntimeError("Docker is not running.")
        # A stopped Streamhouse ("sinc stop") still has its containers and volumes, and "sinc down"
        # at the end would delete them. Refuse while any container of the project exists.
        if docker("ps", "-aq", "--filter", f"label=com.docker.compose.project={PROJECT}").stdout.strip():
            raise RuntimeError("A sinc Streamhouse exists on this machine, running or stopped. "
                               "Remove it first (sinc down), then run this again.")
        shutil.rmtree(HOME, ignore_errors=True)
        os.makedirs(os.path.join(HOME, "logs"))
        say(f"sinc end-to-end test. Demos: {' '.join(cls.demos)}. SINC_HOME: {HOME}")
        cls.addClassCleanup(cls.finish)
        cls.timed("sinc up --demo", lambda: sinc("up", "--demo", "--quiet"))
        cls.up = True

    @classmethod
    def finish(cls):
        logs = os.path.join(HOME, "logs")
        # After every test: nothing they did may leave the stack unhealthy. Only when the stack
        # came up, and raised last, so the logs are saved and "sinc down" runs anyway.
        doctor_failed = None
        if cls.up:
            try:
                cls.timed("sinc doctor", lambda: sinc("doctor"))
            except AssertionError as e:
                doctor_failed = e
        # What explains a failure later: every container's log and the exact images that ran.
        with open(os.path.join(logs, "containers.log"), "w") as f:
            f.write(compose("logs", "--no-color", "--timestamps").stdout)
        with open(os.path.join(logs, "images.txt"), "w") as f:
            f.write(docker("image", "ls", "--digests", "--format", "{{.Repository}}:{{.Tag}} {{.Digest}} {{.Size}}").stdout)
        with open(os.path.join(logs, "e2e-summary.txt"), "w") as f:
            f.write("\n".join(cls.summary) + "\n")
        say("\nSummary:\n" + "\n".join(cls.summary) + f"\nLogs: {logs}")
        if KEEP:
            say(f"Left running (SINC_E2E_KEEP=1). Remove it with: SINC_HOME={HOME} {SINC} down")
        elif sinc("down", check=False, quiet=True) != 0:
            raise AssertionError(f"sinc down failed, containers may be left. See {logs}/down.log")
        if doctor_failed:
            raise AssertionError(f"sinc doctor found problems after the tests: {doctor_failed}")

    @classmethod
    def timed(cls, name, step):
        say(f"\n== {name}")
        start, result = time.time(), "FAIL"
        try:
            value = step()
            result = "ok"
            return value
        finally:
            cls.summary.append(f"{name:<24} {time.time() - start:5.0f}s  {result}")

    def saved_port(self, name, default):
        with open(os.path.join(HOME, "config.env")) as f:
            for line in f:
                if line.startswith(f"SAVED_{name}_PORT="):
                    return line.split("=", 1)[1].strip()
        return default

    def ui_port(self):
        return self.saved_port("UI", "8090")

    def gateway(self):
        """A gateway session with sinc's Fluss catalog, as the workbench opens one."""
        with open(os.path.join(HOME, "ui", "config.json")) as f:
            config = json.load(f)
        gw = Gateway(self.ui_port())
        gw.open(config.get("s3Key", ""), config.get("s3Secret", ""))
        return gw

    def wait_for_count(self, gw, sql, enough, timeout, what, pause=5):
        """Run a COUNT(*) query until enough(count) holds. Fails after timeout seconds."""
        start = time.time()
        deadline = start + timeout
        tries = count = 0
        while True:
            tries += 1
            try:
                rows = gw.run(sql, deadline)
            except TimeoutError:
                rows = []
            count = int(rows[0][0]) if rows and rows[0] else 0
            if enough(count):
                say(f"  {what}: {count} rows after {time.time() - start:.0f}s, {tries} queries")
                return count
            if time.time() > deadline:
                self.fail(f"{what}: still {count} rows after {timeout}s and {tries} queries:\n{sql}")
            time.sleep(pause)

    # ---- Cleanup after each test, so its lake tables don't slow down tiering
    # for the next one (see the top of this file). Best effort:
    # a failure here is reported in the summary, it does not hide the test's own result.

    @classmethod
    def cleanup_step(cls, name, step):
        try:
            cls.timed(name, step)
        except Exception as e:   # noqa: BLE001 -- reported, never raised
            say(f"  {name} failed: {e}")

    def tables(self):
        """The tables in sinc's Fluss database."""
        return {row[0] for row in self.gateway().run("SHOW TABLES", time.time() + 60)}

    # Flink job states that mean the job no longer runs.
    DONE = ("CANCELED", "FINISHED", "FAILED")

    def wait_until_stopped(self, gw, matches, what):
        """Waits until no job whose name matches is in a running state (FAILING and
        RECONCILING count as running). Cancelling takes a moment after the stop."""
        deadline = time.time() + 60
        while True:
            busy = [name for _, name, status, *_ in gw.run("SHOW JOBS", deadline)
                    if matches(name) and status not in self.DONE]
            if not busy:
                return
            if time.time() > deadline:
                raise RuntimeError(f"{what} did not stop within 60s: {', '.join(busy)}")
            time.sleep(1)

    def stop_demo(self, demo):
        """Stops the demo's jobs and waits until they are gone. Its tables stay."""
        def stop():
            # "sinc demo stop" returns while the jobs are still cancelling, so wait: a job left
            # running would carry on into the next checks, and a job writing into a table that
            # is dropped later fails and restarts forever.
            sinc("demo", "stop", demo, quiet=True)
            self.wait_until_stopped(self.gateway(), lambda name: name.startswith(f"sinc-{demo}-"), f"the {demo} jobs")
        self.cleanup_step(f"stop {demo}", stop)

    def drop_tables_made(self, keep):
        """Drops every table that is not in keep, so they don't slow down tiering for other tests."""
        def drop():
            gw = self.gateway()
            made = sorted(self.tables() - keep)
            for table in made:
                gw.run(f"DROP TABLE IF EXISTS `{table}`", time.time() + 60)
            if made:
                say(f"  dropped {', '.join(made)}")
        self.cleanup_step("drop the demo tables", drop)

    def drop_table(self, table):
        self.cleanup_step(f"drop {table}", lambda: self.gateway().run(f"DROP TABLE IF EXISTS `{table}`", time.time() + 60))

    def remove_connection(self, table):
        """What the README says to do to remove a Kafka connection, then the table."""
        def remove():
            # sinc start would bring the connection back from this file.
            pipeline = os.path.join(HOME, "pipelines", f"kafka_{table}.sql")
            if os.path.exists(pipeline):
                os.remove(pipeline)
            gw = self.gateway()
            for job_id, name, status, *_ in gw.run("SHOW JOBS", time.time() + 60):
                if table in name and status not in self.DONE and status != "CANCELLING":
                    gw.run(f"STOP JOB '{job_id}'", time.time() + 60)
                    say(f"  stopped the job {name}")
            # Like a demo's jobs: no job may still write into the table when it goes.
            self.wait_until_stopped(gw, lambda name: table in name, f"the jobs writing into {table}")
            gw.run(f"DROP TABLE IF EXISTS `{table}`", time.time() + 60)
        self.cleanup_step(f"remove {table}", remove)

    @classmethod
    def stop_kafka(cls):
        def stop():
            done = compose("rm", "--stop", "--force", "-v", "kafka", files=[KAFKA_COMPOSE])
            if done.returncode != 0:
                raise RuntimeError(f"docker compose rm kafka exited with {done.returncode}: {done.stderr.strip()}")
        cls.cleanup_step("kafka broker stop", stop)

    def lake_rows(self, demo):
        """Run the demo's first batch notebook cell until it counts rows in the lake."""
        with open(os.path.join(HOME, "ui", "demos", f"{demo}.json")) as f:
            notebook = json.load(f)
        cell = next((c for c in notebook.get("cells", []) if c.get("type") == "sql" and c.get("mode") == "batch"), None)
        self.assertIsNotNone(cell, f"the {demo} notebook has no batch SQL cell")
        sql = cell["sql"]
        self.assertTrue("$lake" in sql and "count(" in sql.lower(),
                        f"the first batch cell of {demo} no longer counts rows in the lake:\n{sql}")
        return self.wait_for_count(self.gateway(), sql, lambda n: n > 0, LAKE_TIMEOUT, f"{demo} in the lake")

    def test_every_demo_reaches_the_lake(self):
        # The lake tables every demo starts with: see the top of this file.
        start = self.tables()
        # Dropped at the end of this test, not after each demo: a user who tries the demos
        # keeps their tables too, and the new table below must reach the lake all the same.
        self.addCleanup(self.drop_tables_made, start)
        for demo in self.demos:
            with self.subTest(demo=demo):
                try:
                    self.timed(f"demo {demo}", lambda: sinc("demo", demo, "--quiet"))
                    self.timed(f"lake {demo}", lambda: self.lake_rows(demo))
                finally:
                    self.stop_demo(demo)
        with self.subTest(check="a new table, with every demo's tables kept"):
            self.timed("new lake table", self.new_table_reaches_the_lake)

    def new_table_reaches_the_lake(self):
        """A new lake table, made the way the workbench makes one, reaches the lake within
        NEW_TABLE_LIMIT seconds, counted from CREATE TABLE. Its 30-second freshness is the floor.
        Only a count seen before the deadline counts: a query that answers late fails."""
        table, gw = "e2e_new_table", self.gateway()
        others = len(self.tables())   # before the clock starts
        start = time.time()
        deadline = start + NEW_TABLE_LIMIT
        gw.run(f"CREATE TABLE `{table}` (`id` INT, `note` STRING) "
               "WITH ('table.datalake.enabled' = 'true', 'table.datalake.freshness' = '30s')", deadline)
        gw.run(f"INSERT INTO `{table}` VALUES (1, 'one'), (2, 'two')", deadline)
        count = tries = 0
        while time.time() < deadline:
            tries += 1
            try:
                rows = gw.run(f"SELECT COUNT(*) FROM `{table}$lake`", deadline)
            except TimeoutError:
                break
            seen = time.time()
            count = int(rows[0][0]) if rows and rows[0] else 0
            if count >= 2 and seen <= deadline:
                say(f"  a new table in the lake, {others} other tables: {count} rows after {seen - start:.0f}s, {tries} queries")
                return
            time.sleep(2)
        self.fail(f"a new table with {others} other tables: {count} of 2 rows in the lake after {NEW_TABLE_LIMIT}s and {tries} queries")

    # ---- The Kafka connector

    @classmethod
    def start_kafka(cls):
        """The broker from tests/kafka.compose.yml, in sinc's project. Removed in the class cleanup."""
        # Registered before the start, so a half-started broker is removed too. It only touches
        # the kafka service of sinc's project, and "sinc down" (--remove-orphans) would remove it
        # anyway. A broker left by an interrupted run makes setUpClass refuse, like any sinc container.
        cls.addClassCleanup(lambda: compose("rm", "--stop", "--force", "-v", "kafka", files=[KAFKA_COMPOSE]))
        started = compose("up", "-d", "kafka", files=[KAFKA_COMPOSE])
        if started.returncode != 0:
            raise AssertionError(f"could not start the Kafka broker:\n{started.stderr}")
        deadline = time.time() + 90
        while kafka("kafka-topics.sh", "--list").returncode != 0:
            if time.time() > deadline:
                logs = compose("logs", "kafka", files=[KAFKA_COMPOSE]).stdout
                raise AssertionError(f"the Kafka broker did not answer within 90s:\n{logs[-3000:]}")
            time.sleep(2)

    def test_kafka_connector_reaches_the_lake(self):
        topic = table = "e2e_kafka"
        # Last in, first out: the broker goes after the connector and its table.
        self.addCleanup(self.stop_kafka)
        self.addCleanup(self.remove_connection, table)
        self.timed("kafka broker", self.start_kafka)

        def send():
            made = kafka("kafka-topics.sh", "--create", "--topic", topic, "--partitions", "1", "--replication-factor", "1")
            self.assertEqual(made.returncode, 0, made.stderr)
            lines = "".join(f'{{"n": {i}}}\n' for i in range(1, KAFKA_MESSAGES + 1))
            sent = kafka("kafka-console-producer.sh", "--topic", topic, stdin=lines)
            self.assertEqual(sent.returncode, 0, sent.stderr)
        self.timed("kafka messages", send)
        self.timed("sinc connect kafka", lambda: sinc("connect", "kafka", "--brokers", "kafka:9092", "--topic", topic, "--table", table))

        def arrive():
            gw = self.gateway()
            # Every message, exactly once, in the Fluss table: the connector read the whole topic.
            self.wait_for_count(gw, f"SELECT COUNT(*) FROM `{table}`", lambda n: n >= KAFKA_MESSAGES, 120, "Kafka messages in Fluss", pause=2)
            n = "JSON_VALUE(`message`, '$.n' RETURNING INT)"
            rows = gw.run(f"SELECT COUNT(*), COUNT(DISTINCT `kafka_offset`), COUNT(DISTINCT {n}), MIN({n}), MAX({n}) FROM `{table}`", time.time() + 60)
            # 200 rows holding 200 different numbers from 1 to 200: each message once, none missing.
            self.assertEqual([int(x) for x in rows[0]], [KAFKA_MESSAGES] * 3 + [1, KAFKA_MESSAGES],
                             "the table should hold each message once: rows, offsets, numbers, smallest, largest")
            # Then lake tiering moved every one of them into Paimon, in one commit or more.
            self.wait_for_count(gw, f"SELECT COUNT(*) FROM `{table}$lake`", lambda n: n >= KAFKA_MESSAGES, LAKE_TIMEOUT, "Kafka messages in the lake", pause=2)
        self.timed("kafka in the lake", arrive)

    # ---- What a website can reach

    def test_websites_cannot_reach_the_stack(self):
        ports = {"workbench": self.ui_port(), "Flink dashboard": self.saved_port("FLINK", "8083")}

        def ask(port, method, path, host=None, headers=None, body=None):
            """One request with exactly this Host, on 127.0.0.1. Returns the status and the headers."""
            conn = http.client.HTTPConnection("127.0.0.1", int(port), timeout=10)
            try:
                conn.request(method, path, body=body, headers=dict({"Host": host or f"localhost:{port}"}, **(headers or {})))
                res = conn.getresponse()
                res.read()
                return res.status, res.headers
            finally:
                conn.close()

        def check():
            for what, port in ports.items():
                with self.subTest(what):
                    # DNS rebinding: a website's own name pointed at 127.0.0.1.
                    for host in ("evil.example", f"evil.example:{port}"):
                        self.assertEqual(ask(port, "GET", "/", host)[0], 421, f"{what}, Host {host}")
                    # What this machine gets: no framing, and no CORS header for another website.
                    for path in ("/", "/overview" if what == "Flink dashboard" else "/api/flink/overview"):
                        status, headers = ask(port, "GET", path, headers={"Origin": "https://evil.example"})
                        self.assertEqual(status, 200, f"{what} {path}")
                        self.assertIn("frame-ancestors 'none'", headers.get("Content-Security-Policy", ""), f"{what} {path}")
                        self.assertEqual(headers.get("X-Frame-Options"), "DENY", f"{what} {path}")
                        self.assertIsNone(headers.get("Access-Control-Allow-Origin"), f"{what} {path}")
            # The storage check answers whatever RustFS says (403 without a signature), but RustFS
            # echoes any Origin in its CORS headers, so those must not get through.
            headers = ask(ports["workbench"], "GET", "/api/storage", headers={"Origin": "https://evil.example"})[1]
            self.assertIsNone(headers.get("Access-Control-Allow-Origin"), "/api/storage")
            flink = ports["Flink dashboard"]
            form = {"Content-Type": "multipart/form-data; boundary=x"}
            body = b'--x\r\nContent-Disposition: form-data; name="jarfile"; filename="a.jar"\r\n\r\nPK\r\n--x--\r\n'
            self.assertEqual(ask(flink, "POST", "/jars/upload", headers=form, body=body)[0], 403, "jar upload")
            self.assertEqual(ask(flink, "POST", "/jobs", headers=form, body=body)[0], 403, "job submission")
            preflight = {"Origin": "https://evil.example", "Access-Control-Request-Method": "PATCH"}
            self.assertEqual(ask(flink, "OPTIONS", "/jobs/overview", headers=preflight)[0], 403, "CORS preflight")
            # A job id that does not exist: even if the check failed, nothing would stop.
            status = ask(ports["workbench"], "PATCH", "/api/flink/jobs/00000000000000000000000000000000?mode=cancel")[0]
            self.assertEqual(status, 403, "PATCH through the workbench without X-Sinc")
            # Flink also stops a job on a plain GET, which the dashboard's Cancel button uses and
            # any website can send. Only the same origin may; a browser says which in Sec-Fetch-Site.
            for port, path in ((flink, "/jobs/00000000000000000000000000000000/yarn-cancel"),
                               (ports["workbench"], "/api/flink/jobs/00000000000000000000000000000000/yarn-cancel")):
                status = ask(port, "GET", path, headers={"Sec-Fetch-Site": "cross-site"})[0]
                self.assertEqual(status, 403, f"cross-site {path}")
            status = ask(flink, "GET", "/jobs/00000000000000000000000000000000/yarn-cancel", headers={"Sec-Fetch-Site": "same-origin"})[0]
            self.assertNotIn(status, (403, 421), "the dashboard's own Cancel button must reach Flink")
        self.timed("websites kept out", check)

    # ---- The freshness dial

    def test_freshness_dial(self):
        table = "e2e_freshness"
        sql, values = freshness_dial()
        values = sorted(values, key=seconds, reverse=True)   # end on the shortest: the lake wait is quickest
        gw = self.gateway()

        def insert(first, last):
            # Fills the table the way a workbench cell would. The gateway runs it as a Flink job.
            rows = ", ".join(f"({i}, 'row {i}')" for i in range(first, last + 1))
            gw.run(f"INSERT INTO `{table}` VALUES {rows}", time.time() + 60)

        self.addCleanup(self.drop_table, table)

        def before():
            # The way sinc creates lake tables, so the dial changes a table that already tiers.
            gw.run(f"CREATE TABLE IF NOT EXISTS `{table}` (`id` INT, `note` STRING) "
                   "WITH ('table.datalake.enabled' = 'true', 'table.datalake.freshness' = '30s')", time.time() + 60)
            insert(1, 10)
            self.wait_for_count(gw, f"SELECT COUNT(*) FROM `{table}$lake`", lambda n: n >= 10, LAKE_TIMEOUT, "rows in the lake before the dial", pause=2)
        self.timed("freshness: lake table", before)

        def turn():
            for value in values:
                # The statement the X-ray's dial runs, from the same JSON block.
                gw.run(sql.replace("{table}", table).replace("{value}", value), time.time() + 60)
                ddl = gw.run(f"SHOW CREATE TABLE `{table}`", time.time() + 60)[0][0]
                self.assertRegex(ddl, rf"'table\.datalake\.freshness'\s*=\s*'{re.escape(value)}'",
                                 f"SHOW CREATE TABLE does not show the dial's value {value}")
                say(f"  freshness {value}: SHOW CREATE TABLE shows it")
        self.timed("freshness: dial", turn)

        def after():
            insert(11, 20)
            # Generous: the dial must not stop tiering, but commit timing on a shared runner is uneven.
            self.wait_for_count(gw, f"SELECT COUNT(*) FROM `{table}$lake`", lambda n: n >= 20, LAKE_TIMEOUT,
                                f"rows in the lake after the dial, at {values[-1]}", pause=2)
        self.timed("freshness: lake after", after)


def kafka(script, *args, stdin=None):
    """Run one of Kafka's scripts inside the broker container, against the broker."""
    paths = [os.path.join(HOME, "docker-compose.yml"), KAFKA_COMPOSE]
    return subprocess.run(["docker", "compose", "-p", PROJECT, "--project-directory", HOME, *[a for p in paths for a in ("-f", p)],
                           "exec", "-T", "kafka", f"/opt/kafka/bin/{script}", "--bootstrap-server", "localhost:9092", *args],
                          input=stdin or "", capture_output=True, text=True, timeout=120)


if __name__ == "__main__":
    unittest.main(verbosity=2)
