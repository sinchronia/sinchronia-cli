# SPDX-License-Identifier: Apache-2.0
"""Tests for the sinc command line, without Docker.

Small stand-ins for "docker" and "curl" (tests/fakes/) play the part of a
healthy Streamhouse, so these tests check sinc's own logic (files, flow,
messages), not Flink or Fluss. Each test class gets its own SINC_HOME and
stand-in state. Its setUpClass runs a short story of sinc commands and keeps
what each one printed; the test methods then check the results, so they do
not depend on the order unittest runs them in.

A story step that sets things up uses must(), so when it fails the class
stops with that step's output instead of failing later tests for the wrong
reason. The stand-ins fail on a call they don't know, and the class stops
then too. When a test fails, its report ends with the story: every sinc
command the class ran, and the last calls the stand-ins got.

    python3 -m unittest discover -s tests -t .      # this module and tests.test_agent
    python3 -m unittest -v tests.test_cli.Cleanup   # one class

SINC_UNDER_TEST picks the sinc to test (default: ./sinc in this checkout).
SINC_TEST_BASH runs it with that bash instead of its #! line: CI on macOS
sets /bin/bash, the bash 3.2 a stock Mac runs sinc with.
"""
import atexit
import glob
import hashlib
import io
import json
import os
import pty
import py_compile
import re
import shutil
import subprocess
import tarfile
import tempfile
import unittest
from collections import namedtuple

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FAKES = os.path.join(ROOT, "tests", "fakes")
# Resolved now: sinc runs from a temporary folder, where a relative path such as dist/sinc means nothing.
SINC = os.path.abspath(os.environ.get("SINC_UNDER_TEST") or os.path.join(ROOT, "sinc"))
BASH = os.environ.get("SINC_TEST_BASH")
# Demos are found by folder, like sinc finds them.
ALL_DEMOS = sorted(d for d in os.listdir(os.path.join(ROOT, "share", "demos"))
                   if os.path.isdir(os.path.join(ROOT, "share", "demos", d)))
STAGES = ["capture", "transport", "transform", "govern", "serve"]

Run = namedtuple("Run", "rc out")

# What tests/fakes/curl serves for a jar from Maven Central.
STANDIN_JAR = b"stand-in jar\n"
JAR_PIN = re.compile(r'^(PAIMON_S3_SHA256|KAFKA_SHA256)="[0-9a-f]{64}"$', re.M)
_STANDIN_SINC = []


def sinc_with_standin_jars():
    """The sinc most tests run: the real one, but pinning the stand-in jar's SHA-256.

    sinc refuses a jar that does not match the hash it pins, and the stand-in
    curl can only serve a stand-in jar. So the tests run a copy of sinc with
    only those 2 lines changed, next to the same share/ folder. JarPins runs
    the real sinc too, and checks that it refuses the stand-in jar.
    """
    if not _STANDIN_SINC:
        folder = tempfile.mkdtemp(prefix="sinc-standin-")
        atexit.register(shutil.rmtree, folder, True)
        with open(SINC, "rb") as f:
            text = f.read()
        digest = hashlib.sha256(STANDIN_JAR).hexdigest()
        text, n = re.subn(JAR_PIN.pattern.encode(), lambda m: m.group(1) + b'="' + digest.encode() + b'"',
                          text, count=2, flags=re.M)
        if n != 2:
            raise AssertionError("sinc should pin 2 jar hashes (PAIMON_S3_SHA256 and KAFKA_SHA256), found %d" % n)
        program = os.path.join(folder, "sinc")
        with open(program, "wb") as f:
            f.write(text)
        os.chmod(program, 0o755)
        share = os.path.join(os.path.dirname(SINC), "share")
        if os.path.isdir(os.path.join(share, "demos")):   # a source checkout: sinc reads share/ next to itself
            os.symlink(share, os.path.join(folder, "share"))
        _STANDIN_SINC.append(program)
    return _STANDIN_SINC[0]


def read(path):
    with open(path, encoding="utf-8") as f:
        return f.read()


def load_json(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


class SincTestCase(unittest.TestCase):
    """Gives each class its own SINC_HOME and stand-in state, then runs its story."""

    @classmethod
    def setUpClass(cls):
        cls.work = tempfile.mkdtemp(prefix="sinc-test-")
        cls.addClassCleanup(shutil.rmtree, cls.work, True)
        cls.home = os.path.join(cls.work, "home")
        cls.state = os.path.join(cls.work, "state")
        cls.log = os.path.join(cls.work, "fake-log")   # outside the state: "docker compose down" clears that
        os.mkdir(cls.state)
        os.mkdir(cls.log)
        cls.steps = []
        # Settings from your own shell, such as SINC_SLOTS, must not change the results.
        env = {k: v for k, v in os.environ.items() if not k.startswith("SINC_")}
        env.update(SINC_HOME=cls.home, FAKE_STATE=cls.state, FAKE_LOG=cls.log, NO_COLOR="1",
                   PATH=FAKES + os.pathsep + os.environ.get("PATH", ""))
        cls.env = env
        cls.story()
        if cls.log_text("unknown.log"):
            raise AssertionError("The stand-ins got calls they don't know. Teach tests/fakes/ the new call, "
                                 "or fix sinc." + cls.report())

    @classmethod
    def story(cls):
        """The sinc commands the class checks. Override it."""

    @classmethod
    def sinc(cls, *args, cwd=None, program=None, answer=None, **extra_env):
        """Runs sinc with no terminal, or, with answer, at a terminal where you type answer."""
        program = program or sinc_with_standin_jars()
        command = [BASH, program, *args] if BASH else [program, *args]
        terminal = pty.openpty() if answer is not None else None
        if terminal:
            os.write(terminal[0], answer.encode() + b"\n")
        try:
            result = subprocess.run(command, env=dict(cls.env, **extra_env), cwd=cwd or cls.work,
                                    stdin=terminal[1] if terminal else subprocess.DEVNULL,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=300)
        finally:
            if terminal:
                os.close(terminal[0])
                os.close(terminal[1])
        run = Run(result.returncode, result.stdout)
        cls.steps.append((args, run))
        return run

    @classmethod
    def must(cls, *args, **kwargs):
        """A story step that sets things up: it has to work, or the class stops here."""
        run = cls.sinc(*args, **kwargs)
        if run.rc != 0:
            raise AssertionError("Story step failed: sinc %s exited with %d:\n%s%s"
                                 % (" ".join(args), run.rc, run.out, cls.report()))
        return run

    @classmethod
    def log_text(cls, name):
        try:
            return read(os.path.join(cls.log, name))
        except FileNotFoundError:
            return ""

    @classmethod
    def report(cls):
        """The story so far: what a reader needs to see why a test failed."""
        lines = ["", "", "The story of %s, in order:" % cls.__name__]
        for args, run in cls.steps:
            lines.append("  $ sinc %s    -> exit %d" % (" ".join(args), run.rc))
            if run.rc != 0:
                lines += ["      | " + line for line in run.out.splitlines()[-8:]]
        unknown = cls.log_text("unknown.log").splitlines()
        if unknown:
            lines += ["Calls the stand-ins don't know:"] + ["  " + c for c in unknown]
        calls = cls.log_text("calls.log").splitlines()
        lines += ["The last %d of %d calls to the stand-ins:" % (min(len(calls), 15), len(calls))]
        lines += ["  " + c for c in calls[-15:]]
        return "\n".join(lines)

    def run(self, result=None):
        """Adds the story to the report of a test that fails."""
        if result is None:
            return super().run(result)
        counts = len(result.failures), len(result.errors)
        outcome = super().run(result)
        for found, start in ((result.failures, counts[0]), (result.errors, counts[1])):
            for i in range(start, len(found)):
                test, trace = found[i]
                if getattr(test, "test_case", test) is self:
                    found[i] = (test, trace + self.report())
        return outcome

    @classmethod
    def path(cls, *parts):
        return os.path.join(cls.home, *parts)

    @classmethod
    def fake(cls, *parts):
        return os.path.join(cls.state, *parts)

    @classmethod
    def fake_text(cls, name):
        """A file the stand-ins keep their state in, such as cancelled.log."""
        try:
            return read(cls.fake(name))
        except FileNotFoundError:
            raise AssertionError("The stand-ins wrote no %s. Their state holds: %s%s"
                                 % (name, sorted(os.listdir(cls.state)), cls.report())) from None

    @classmethod
    def jobs_now(cls):
        """The demo jobs the stand-in Flink runs, sorted."""
        return sorted(f[len("job."):] for f in os.listdir(cls.state) if f.startswith("job.sinc-"))

    @classmethod
    def write_extra(cls, *jobs):
        """Jobs that run in the stand-in Flink next to sinc's own: id|name|state|start-time."""
        with open(cls.fake("extra"), "w", encoding="utf-8") as f:
            f.write("".join(j + "\n" for j in jobs))

    @classmethod
    def notebooks(cls):
        """The demo notebooks published to the workbench (index.json is a list, not a notebook)."""
        for f in sorted(glob.glob(cls.path("ui", "demos", "*.json"))):
            d = load_json(f)
            if isinstance(d, dict):
                yield f, d

    def assertFails(self, run):
        self.assertNotEqual(run.rc, 0, run.out)

    def assertWorks(self, run):
        self.assertEqual(run.rc, 0, run.out)

    def assertLine(self, pattern, run):
        self.assertRegex(run.out, re.compile(pattern, re.M))


class NothingRunning(SincTestCase):
    """Commands that need no Streamhouse."""

    @classmethod
    def story(cls):
        cls.version = cls.sinc("version")
        cls.help = cls.sinc("help")
        cls.demos = cls.sinc("demos")
        cls.nonsense = cls.sinc("nonsense")
        cls.doctor = cls.sinc("doctor")
        cls.completion = cls.sinc("completion")

    def test_version_prints_the_release(self):
        self.assertIn("sinc             " + read(os.path.join(ROOT, "VERSION")).strip(), self.version.out)

    def test_help_lists_the_load_command(self):
        self.assertIn("load <file.csv>", self.help.out)

    def test_demos_lists_every_demo(self):
        listed = re.findall(r"^  (%s) " % "|".join(ALL_DEMOS), self.demos.out, re.M)
        self.assertEqual(sorted(listed), ALL_DEMOS, self.demos.out)

    def test_an_unknown_command_fails(self):
        self.assertFails(self.nonsense)

    def test_doctor_without_a_streamhouse_fails(self):
        self.assertFails(self.doctor)

    def test_completion_defines_the_function(self):
        self.assertIn("complete -F _sinc sinc", self.completion.out)

    def test_completion_lists_every_demo(self):
        # sinc finds demos by folder, but its shell completion names them: a new demo goes in both.
        for word, extra in (("demo", ["stop"]), ("stop", [])):
            with self.subTest(after=word):
                m = re.search(r'^\s*%s\) COMPREPLY=\(\$\(compgen -W "([^"]*)"' % word, self.completion.out, re.M)
                self.assertTrue(m, self.completion.out)
                self.assertEqual(sorted(m.group(1).split()), sorted(ALL_DEMOS + extra))


class DemoSkill(unittest.TestCase):
    """The skill for writing demos, which ships with sinc."""

    SKILL = os.path.join(ROOT, "share", "skills", "create-a-sinc-demo", "SKILL.md")

    def test_the_skill_for_making_demos_is_in_place(self):
        t = read(self.SKILL).split("---")
        for want in ("name: create-a-sinc-demo", "description:"):
            self.assertIn(want, t[1])
        self.assertIn("sinc demo new", t[2])

    def test_coding_agents_find_the_skill_in_a_checkout(self):
        for agent in (".agents", ".claude"):
            with self.subTest(agent=agent):
                self.assertEqual(read(os.path.join(ROOT, agent, "skills", "create-a-sinc-demo", "SKILL.md")), read(self.SKILL))


class FirstUp(SincTestCase):
    """The first "sinc up" on a machine: Docker memory, downloads, progress."""

    @classmethod
    def story(cls):
        cls.low_memory = cls.sinc("up", FAKE_DOCKER_MEMORY="1073741824")
        cls.unknown_demo = cls.sinc("up", "--demo=nope")
        open(cls.fake("offline"), "w").close()
        cls.offline = cls.sinc("up")
        os.remove(cls.fake("offline"))
        cls.first = cls.must("up")
        cls.second = cls.must("up")
        os.remove(cls.fake("up.calls"))
        cls.quiet = cls.sinc("up", "--quiet")
        cls.quiet_calls = cls.fake_text("up.calls")
        cls.doctor = cls.sinc("doctor")

    def test_up_refuses_to_start_with_1_gb_of_docker_memory(self):
        self.assertFails(self.low_memory)
        self.assertIn("Give Docker", self.low_memory.out)

    def test_up_rejects_an_unknown_demo(self):
        self.assertFails(self.unknown_demo)

    def test_the_first_up_downloads_the_images_and_shows_it(self):
        self.assertIn("Downloading 7 of 7 images.", self.offline.out)

    def test_a_failed_download_stops_with_advice(self):
        self.assertFails(self.offline)
        self.assertIn("Check your internet connection", self.offline.out)

    def test_up_shows_dockers_progress(self):
        self.assertIn("(docker shows its download progress here)", self.first.out)
        self.assertIn("(docker shows its container progress here)", self.first.out)

    def test_up_says_how_many_containers_it_starts(self):
        self.assertIn("Starting 9 containers:", self.first.out)

    def test_up_without_a_demo_says_loudly_that_it_is_empty(self):
        self.assertIn("No data yet. Load a demo:  sinc demo", self.first.out)

    def test_a_second_up_downloads_nothing_and_only_checks(self):
        self.assertIn("all 7 already on this machine", self.second.out)
        self.assertIn("Checking the 9 containers:", self.second.out)

    def test_up_quiet_hides_dockers_output(self):
        self.assertNotIn("(docker shows", self.quiet.out)

    def test_up_quiet_lets_docker_download_quietly(self):
        self.assertIn("--quiet-pull", self.quiet_calls)

    def test_doctor_says_healthy_but_empty(self):
        self.assertIn("Healthy, but empty", self.doctor.out)


class UpWithDemo(SincTestCase):
    """ "sinc up --demo", the files it writes, and the commands that read them."""

    @classmethod
    def story(cls):
        cls.up = cls.sinc("up", "--demo")
        with open(cls.path("ui", "demos", "gone.json"), "w", encoding="utf-8") as f:
            f.write('{"id":"gone"}\n')
        cls.must("up", "--quiet")
        cls.agent = cls.sinc("agent")
        cls.again = cls.sinc("up")
        cls.doctor = cls.sinc("doctor")
        cls.peek = cls.sinc("peek")
        cls.urls = cls.sinc("urls")

    def test_up_demo_starts_the_streamhouse_with_the_orders_demo(self):
        self.assertWorks(self.up)
        self.assertIn("Streamhouse is up.", self.up.out)
        self.assertIn("Demo: orders", self.up.out)

    def test_the_tiering_job_polls_every_second(self):
        # 1 due lake table per poll, and every lake table stays in the queue: at 10 seconds, a new
        # table waited about 200 seconds after all demos were tried. See start_tiering in sinc.
        runs = [c for c in self.log_text("calls.log").splitlines() if "flink run" in c and "tiering" in c]
        self.assertTrue(runs, "sinc up started no tiering job")
        for run in runs:
            self.assertIn("--fluss.tiering.poll.table.interval 1s", run)

    def test_the_compose_file_is_rendered_without_template_tokens(self):
        compose = read(self.path("docker-compose.yml"))
        self.assertTrue(compose)
        self.assertNotIn("@@", compose)

    def test_no_template_tokens_are_left_in_the_sql(self):
        for dirpath, _dirs, files in os.walk(self.path("sql")):
            for name in files:
                self.assertNotIn("@@", read(os.path.join(dirpath, name)), name)

    def test_the_web_ui_files_are_in_place(self):
        for name in ("index.html", "config.json", "sinchronia-by-ververica-on-dark.svg", "favicon.svg",
                     "fonts/Geist-Medium.woff2", "fonts/Geist-Bold.woff2", "fonts/GeistMono-Medium.woff2",
                     "fonts/GeistMono-Bold.woff2", "fonts/OFL.txt"):
            self.assertGreater(os.path.getsize(self.path("ui", name)), 0, name)

    def test_the_web_ui_loads_nothing_from_other_sites(self):
        html = read(self.path("ui", "index.html"))
        self.assertNotRegex(html, r'\bsrc="(https?:)?//')
        self.assertNotRegex(html, r'<link\b[^>]*\bhref="(https?:)?//')
        self.assertNotIn("@import", html)
        self.assertNotRegex(html, r'url\((["\']?)(https?:)?//')

    def test_the_web_ui_counts_the_rows_in_the_lake(self):
        html = read(self.path("ui", "index.html"))
        self.assertIn("askBatch('SELECT COUNT(*) AS n FROM ' + table + '$lake')", html)

    def test_a_demo_from_an_earlier_version_is_cleared_away(self):
        self.assertFalse(os.path.exists(self.path("ui", "demos", "gone.json")))

    def test_sample_csv_files_are_published_for_the_web_ui(self):
        for name in ("coffee_orders.csv", "index.json"):
            self.assertGreater(os.path.getsize(self.path("ui", "samples", name)), 0, name)

    def test_the_compose_file_is_strict_yaml_with_11_services(self):
        class Strict(yaml.SafeLoader):
            pass

        def mapping(loader, node, deep=False):
            seen = set()
            for k, _ in node.value:
                key = loader.construct_object(k, deep=deep)
                self.assertNotIn(key, seen, "duplicate key: %s" % key)
                seen.add(key)
            return yaml.SafeLoader.construct_mapping(loader, node, deep)

        Strict.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, mapping)
        text = read(self.path("docker-compose.yml"))
        d = yaml.load(text, Loader=Strict)
        self.assertIn("taskmanager.numberOfTaskSlots: 10", text, "ten slots unless asked otherwise")
        self.assertEqual(len(d["services"]), 11)
        self.assertEqual(d["services"]["agent"]["ports"], ["127.0.0.1:8091:8000"], "the agent endpoint must only listen on this machine")
        for name, s in d["services"].items():
            for v in s.get("volumes", []):
                self.assertIn(":", v, name)

    def test_the_ports_are_saved(self):
        self.assertIn("SAVED_UI_PORT=8090", read(self.path("config.env")))

    def test_the_agent_endpoint_files_are_in_place(self):
        py_compile.compile(self.path("agent", "server.py"), cfile=os.path.join(self.work, "server.pyc"), doraise=True)

    def test_the_web_ui_knows_the_agent_address(self):
        self.assertIn('"agentUrl": "http://localhost:8091/mcp"', read(self.path("ui", "config.json")))

    def test_sinc_agent_shows_how_to_connect_claude_code(self):
        self.assertIn("claude mcp add --transport http sinc http://localhost:8091/mcp", self.agent.out)

    def test_up_is_safe_to_run_twice(self):
        self.assertWorks(self.again)

    def test_doctor_is_green(self):
        self.assertIn("Nothing on fire.", self.doctor.out)

    def test_peek_reads_the_active_demo(self):
        self.assertIn("(peek output)", self.peek.out)

    def test_urls_shows_the_web_ui_and_the_agent_endpoint(self):
        self.assertIn("http://localhost:8090", self.urls.out)
        self.assertIn("http://localhost:8091/mcp", self.urls.out)


class OnlyThisMachine(SincTestCase):
    """What other websites and other machines can reach: ports, Host checks, Flink job upload, storage password."""

    @classmethod
    def story(cls):
        cls.must("up", "--demo", "--quiet")
        cls.compose = yaml.safe_load(read(cls.path("docker-compose.yml")))
        cls.nginx = read(cls.path("nginx.conf"))
        cls.secret = read(cls.path("s3-secret")).strip()
        cls.secret_mode = os.stat(cls.path("s3-secret")).st_mode & 0o777
        cls.written = [read(cls.path("docker-compose.yml")), read(cls.path("ui", "config.json")),
                       read(cls.path("sql", "session.sql")), read(cls.path("sql", "demos", "orders.sql"))]
        csv = os.path.join(cls.work, "coffee.csv")
        with open(csv, "w", encoding="utf-8") as f:
            f.write("id,drink\n1,flat white\n")
        cls.must("load", csv)
        cls.must("connect", "kafka", "--brokers", "host.docker.internal:9092", "--topic", "web.events")
        cls.must("share", "bundle.tar.gz", cwd=cls.work)
        cls.pipelines = {}
        for where in ("pipelines", os.path.join("ui", "pipelines"), os.path.join("sql", "pipelines")):
            for name in ("load_coffee.sql", "kafka_web_events.sql"):
                cls.pipelines[os.path.join(where, name)] = read(cls.path(where, name))
        with tarfile.open(os.path.join(cls.work, "bundle.tar.gz")) as tar:
            cls.bundle = {m.name: tar.extractfile(m).read().decode("utf-8", "replace") for m in tar.getmembers() if m.isfile()}
        os.chmod(cls.path("s3-secret"), 0o644)      # copied, or made readable by hand
        cls.must("up", "--quiet")
        cls.secret_again = read(cls.path("s3-secret")).strip()
        cls.secret_mode_again = os.stat(cls.path("s3-secret")).st_mode & 0o777
        cls.urls = cls.sinc("urls")
        cls.must("down")
        cls.must("up", "--quiet")
        cls.secret_after_down = read(cls.path("s3-secret")).strip()

    def test_every_published_port_listens_on_loopback_only(self):
        published = [p for s in self.compose["services"].values() for p in s.get("ports", [])]
        self.assertEqual(len(published), 5, published)
        for port in published:
            self.assertTrue(port.startswith("127.0.0.1:"), port)

    def test_flink_is_reached_only_through_the_workbench_proxy(self):
        self.assertNotIn("ports", self.compose["services"]["jobmanager"])
        self.assertIn("127.0.0.1:8083:8081", self.compose["services"]["ui"]["ports"])

    def test_flink_takes_no_job_upload(self):
        self.assertIn("web.submit.enable: false", self.compose["services"]["jobmanager"]["environment"][0])
        flink = self.nginx.split("listen 8081;")[1]
        self.assertIn("limit_except GET PATCH { deny all; }", flink)

    def test_the_proxy_answers_only_to_this_machines_host_names(self):
        self.assertNotIn("@@", self.nginx)
        for host in ('"localhost:8090" 1;', '"127.0.0.1:8090" 1;', '"localhost:8083" 1;', '"127.0.0.1:8083" 1;'):
            self.assertIn(host, self.nginx)
        self.assertEqual(self.nginx.count("return 421;"), 2)

    def test_the_proxy_hides_flinks_cors_headers_and_refuses_frames(self):
        self.assertEqual(self.nginx.count("proxy_hide_header Access-Control-Allow-Origin;"), 4)
        self.assertEqual(self.nginx.count("frame-ancestors 'none'"), 2)

    def test_stopping_a_job_with_get_needs_the_same_origin(self):
        # The Flink dashboard's Cancel button sends GET /jobs/<id>/yarn-cancel; any website can send a GET.
        self.assertEqual(self.nginx.count('if ($uri ~* "/yarn-(cancel|stop)")'), 2)
        self.assertIn('"same-origin" 1;', self.nginx)

    def test_the_agent_knows_its_published_port(self):
        self.assertIn("SINC_PUBLIC_PORT=8091", self.compose["services"]["agent"]["environment"])

    def test_the_storage_password_is_random_and_private(self):
        self.assertRegex(self.secret, r"^[0-9a-f]{32}$")
        self.assertEqual(self.secret_mode, 0o600)
        for text in self.written:
            self.assertIn(self.secret, text)

    def test_up_makes_an_existing_storage_password_private_again(self):
        self.assertEqual(self.secret_mode_again, 0o600)

    def test_the_storage_password_belongs_to_the_install_and_survives_down(self):
        self.assertEqual(self.secret, self.secret_again)
        self.assertEqual(self.secret, self.secret_after_down)

    def test_pipeline_files_and_bundles_hold_a_placeholder_not_the_password(self):
        for path, text in self.pipelines.items():
            with self.subTest(path=path):
                if path.startswith("sql"):      # the copy Flink runs
                    self.assertIn(self.secret, text)
                    self.assertNotIn("@@", text)
                else:
                    self.assertNotIn(self.secret, text)
                    self.assertIn("'@@S3_SECRET@@'", text)
        # macOS tar adds "._" files with extended attributes; only the pipelines count.
        self.assertEqual(sorted(n for n in self.bundle if n.endswith(".sql") and "._" not in n),
                         ["pipelines/kafka_web_events.sql", "pipelines/load_coffee.sql"])
        for name, text in self.bundle.items():
            self.assertNotIn(self.secret, text, name)

    def test_urls_shows_the_storage_password(self):
        self.assertIn("sinc / " + self.secret, self.urls.out)


class DemoContent(SincTestCase):
    """The demos as published to the workbench: notebooks, SQL and the reserved words of Flink."""

    @classmethod
    def story(cls):
        cls.must("up", "--demo", "--quiet")

    def demo_sql(self, d):
        return read(self.path("ui", "demos", d["id"] + ".sql"))

    def test_every_demo_notebook_is_published(self):
        self.assertEqual(sorted(d["id"] for _f, d in self.notebooks()), ALL_DEMOS)

    def test_the_demo_index_lists_every_demo_orders_first(self):
        d = load_json(self.path("ui", "demos", "index.json"))
        self.assertEqual(sorted(d), ALL_DEMOS)
        self.assertEqual(d[0], "orders")

    def test_every_notebook_names_its_jobs_and_has_the_five_chapters(self):
        for f, d in self.notebooks():
            with self.subTest(notebook=os.path.basename(f)):
                self.assertIn(d["marker"], d["jobs"])
                self.assertTrue(all(k.startswith(d["prefix"]) for k in d["jobs"]))
                self.assertGreaterEqual(sum(1 for c in d["cells"] if c["type"] == "sql"), 8)
                self.assertIn(d["summary"], d["tables"])
                self.assertEqual([c["stage"] for c in d["cells"] if c.get("stage")], STAGES)
                sql = self.demo_sql(d)
                for job, spec in d["jobs"].items():   # a job the workbench deploys later is not in the SQL file
                    self.assertTrue(spec.get("deployed") or ("'pipeline.name' = '%s'" % job) in sql, job)
                self.assertTrue(sql.rstrip().endswith("RESET 'pipeline.name';"))

    def test_the_first_batch_cell_counts_the_main_table_in_the_lake(self):
        # The end-to-end test runs this cell until rows reach the lake: what a Streamhouse promises.
        for f, d in self.notebooks():
            with self.subTest(notebook=os.path.basename(f)):
                cell = next(c for c in d["cells"] if c["type"] == "sql" and c.get("mode") == "batch")
                self.assertIn(d["main"], d["lake"])
                self.assertRegex(cell["sql"], r"(?is)\bcount\s*\(.*\bfrom\s+`?%s`?\$lake\b" % re.escape(d["main"]))

    def test_no_demo_uses_a_flink_reserved_word_as_a_bare_name(self):
        reserved = {line.strip() for line in read(os.path.join(ROOT, "tests", "flink-reserved.txt")).splitlines()
                    if line.strip() and not line.startswith("#")}
        functions = {"COUNT", "SUM", "AVG", "MAX", "MIN", "RAND", "EXP"}
        files = glob.glob(self.path("ui", "demos", "*.sql")) + glob.glob(self.path("sql", "demos", "*.peek.sql"))
        texts = [read(f) for f in files]
        for _f, d in self.notebooks():
            texts += [c["sql"] for c in d["cells"] if c["type"] == "sql"]
            x = d.get("experiments", {})
            if "follow" in x:
                texts += [re.sub(r"\{\w+\}", "1", x["follow"]["insert"])]
                texts += [re.sub(r"\{\w+\}", "1", s["sql"]) for s in x["follow"]["stops"]]
            if "race" in x:
                texts += [x["race"]["live"], x["race"]["batch"]]
        bad = set()
        for s in texts:
            s = re.sub(r"'(?:[^']|'')*'", " ", s)
            s = re.sub(r"--.*", "", s)
            s = re.sub(r"`[^`]*`", " ", s)
            bad |= {w for w in re.findall(r"[A-Za-z_][A-Za-z0-9_]*", s)
                    if w != w.upper() and w.upper() in reserved and w.upper() not in functions}
        self.assertFalse(bad, sorted(bad))

    def test_every_model_demo_has_a_train_and_a_deploy_cell_that_match_its_sql(self):
        seen = 0
        for f, d in self.notebooks():
            if d.get("group") != "ml":
                continue
            seen += 1
            with self.subTest(notebook=os.path.basename(f)):
                train = [c for c in d["cells"] if c["type"] == "train"][0]
                deploy = [c for c in d["cells"] if c["type"] == "deploy"][0]
                sql = self.demo_sql(d)
                self.assertEqual(train["table"], deploy["source"])
                self.assertEqual(deploy["job"], d["prefix"] + "model")
                self.assertIn(deploy["job"], d["jobs"])
                self.assertEqual(train["kind"], deploy["kind"])
                self.assertIn(train["kind"], ("classify", "regress"))
                self.assertTrue(train["labels"]["noun"])
                self.assertIn(deploy["target"], d["tables"])
                self.assertIn(deploy["key"], [c[0] for c in deploy["columns"]])
                for col in [x["col"] for x in train["features"]] + [train["label"]] + [c[0] for c in deploy["columns"]]:
                    self.assertIn("`%s`" % col, sql)
        self.assertEqual(seen, 4)

    def test_expectation_and_action_cells_are_well_formed(self):
        rules_allowed = [r"^(\w+) is not null$", r"^(\w+) is unique$", r"^(\w+) between -?\d+(\.\d+)? and -?\d+(\.\d+)?$",
                         r"^(\w+) in .+$", r"^lake is fresh within \d+ seconds?$", r"^rows keep arriving$"]
        expects = 0
        for f, d in self.notebooks():
            with self.subTest(notebook=os.path.basename(f)):
                known = self.demo_sql(d) + " ".join(s for c in d["cells"] if c["type"] == "action" for s in c["statements"])
                for c in d["cells"]:
                    if c["type"] == "expect":
                        expects += 1
                        self.assertIn(c["table"], d["tables"])
                        self.assertTrue(c["rules"])
                        for rule in c["rules"]:
                            m = [x for x in (re.match(p, rule) for p in rules_allowed) if x]
                            self.assertTrue(m, rule)
                            if m[0].groups() and m[0].group(1) and not rule.startswith(("lake", "rows")):
                                self.assertIn("`%s`" % m[0].group(1), known, rule)
                    if c["type"] == "action":
                        self.assertTrue(c["label"] and c["statements"] and c["done"])
                        if c.get("job"):
                            self.assertIn(c["job"], d["jobs"])
                            self.assertTrue(d["jobs"][c["job"]].get("deployed"), c["job"])
                        if c.get("guard"):
                            self.assertIn(c["guard"]["table"], d["tables"])
                            self.assertIn(c["guard"]["want"], ("missing", "present"))
        self.assertEqual(expects, 5)

    def test_the_experiments_are_well_formed(self):
        follow = race = 0
        for f, d in self.notebooks():
            if "experiments" not in d:
                continue
            x = d["experiments"]
            sql = self.demo_sql(d)
            with self.subTest(notebook=os.path.basename(f)):
                if "follow" in x:
                    follow += 1
                    c = x["follow"]
                    known = {"id"} | {fld["name"] for fld in c["fields"]}
                    for fld in c["fields"]:
                        self.assertIn(fld["type"], ("number", "select"))
                        if fld["type"] == "select":
                            self.assertIn(fld["value"], fld["options"])
                            self.assertTrue(all(re.match(r"^[A-Za-z0-9_]+$", o) for o in fld["options"]), fld["name"])
                        else:
                            self.assertTrue(fld["min"] <= fld["value"] <= fld["max"], fld["name"])
                    self.assertLessEqual(set(re.findall(r"\{(\w+)\}", c["insert"])), known)
                    self.assertTrue(c["insert"].startswith("INSERT INTO "))
                    self.assertIn(re.match(r"INSERT INTO (\w+)", c["insert"]).group(1), sql)
                    for s in c["stops"]:
                        self.assertLessEqual(set(re.findall(r"\{(\w+)\}", s["sql"])), known, s["label"])
                        table = re.search(r"FROM (\w+)", s["sql"]).group(1)
                        self.assertTrue(table in d["tables"] or table in sql, table)
                        known |= {n.strip() for n in s["sql"][7:s["sql"].index(" FROM ")].split(",")}
                        self.assertLessEqual(set(re.findall(r"\{(\w+)\}", s.get("say", ""))), known, s["label"])
                    self.assertTrue(c["stops"][-1].get("slow"))
                    self.assertIn("$lake", c["stops"][-1]["sql"])
                if "race" in x:
                    race += 1
                    c = x["race"]
                    self.assertIn("$lake", c["batch"])
                    self.assertIn("GROUP BY", c["batch"])
                    self.assertNotIn("$lake", c["live"])
                    for col in (c["key"], c["value"], c.get("count", c["value"])):
                        self.assertIn(col, c["batch"])
                        self.assertIn(col, c["live"])
        self.assertEqual((follow, race), (2, 2))


class DemoSwitching(SincTestCase):
    """One demo at a time: starting, keeping and stopping demos."""

    @classmethod
    def story(cls):
        cls.must("up", "--demo")
        cls.demos = cls.sinc("demos")
        cls.fraud = cls.sinc("demo", "fraud")
        cls.jobs_after_fraud = cls.jobs_now()
        cls.cancelled = cls.fake_text("cancelled.log").splitlines()
        cls.must("demo", "logistics", "--keep")
        cls.jobs_after_keep = cls.jobs_now()
        cls.stop_fraud = cls.sinc("demo", "stop", "fraud")
        cls.jobs_after_stop_fraud = cls.jobs_now()
        cls.must("demo", "stop")
        cls.jobs_after_stop = cls.jobs_now()
        cls.stop_again = cls.sinc("demo", "stop")
        cls.stop_unknown = cls.sinc("demo", "stop", "nope")
        cls.doctor = cls.sinc("doctor")
        cls.loads = {name: cls.sinc("demo", name) for name in ("clickstream", "iot", "cdc")}
        cls.jobs_at_end = cls.jobs_now()

    def test_demos_marks_orders_as_running(self):
        self.assertLine(r"^  orders +RUNNING", self.demos)

    def test_starting_fraud_stops_orders_first(self):
        self.assertIn("Demo: orders         stopped to make room", self.fraud.out)
        self.assertIn("Demo: fraud", self.fraud.out)
        self.assertEqual(self.jobs_after_fraud, ["sinc-fraud-main", "sinc-fraud-summary"])

    def test_all_three_orders_jobs_were_cancelled(self):
        self.assertEqual(len([j for j in self.cancelled if j.startswith("sinc-orders-")]), 3)

    def test_a_finished_job_with_the_same_name_is_not_cancelled_again(self):
        self.assertNotIn("old1", self.cancelled)

    def test_keep_runs_a_second_demo_next_to_the_first(self):
        self.assertEqual(self.jobs_after_keep, ["sinc-fraud-main", "sinc-fraud-summary", "sinc-logistics-main", "sinc-logistics-summary"])

    def test_demo_stop_name_stops_only_that_demo_and_keeps_its_tables(self):
        self.assertEqual(self.jobs_after_stop_fraud, ["sinc-logistics-main", "sinc-logistics-summary"])
        self.assertIn("tables and rows are kept", self.stop_fraud.out)

    def test_demo_stop_stops_everything(self):
        self.assertEqual(self.jobs_after_stop, [])

    def test_demo_stop_with_nothing_running_says_so(self):
        self.assertIn("No demo was running.", self.stop_again.out)

    def test_demo_stop_rejects_an_unknown_demo(self):
        self.assertFails(self.stop_unknown)

    def test_doctor_says_healthy_but_empty_after_stopping(self):
        self.assertIn("Healthy, but empty", self.doctor.out)

    def test_each_demo_loads_and_only_the_last_runs(self):
        for name, run in self.loads.items():
            with self.subTest(demo=name):
                self.assertIn("Demo: " + name, run.out)
        self.assertEqual(self.jobs_at_end, ["sinc-cdc-main", "sinc-cdc-summary"])

    def test_the_activity_log_is_valid_json_lines(self):
        with open(self.path("ui", "activity.jsonl"), encoding="utf-8") as f:
            rows = [json.loads(line) for line in f if line.strip()]
        self.assertGreaterEqual(len(rows), 8)
        self.assertTrue(all("what" in r and "t" in r for r in rows))
        self.assertTrue(any(r.get("sql") == "demos/fraud.sql" for r in rows))
        self.assertTrue(any("demo stop" in r["what"] for r in rows))


# Jobs in the stand-in Flink that do not belong to the running cdc demo, plus one of your own (u1).
MESS = ("c1|collect|RUNNING|1001", "c2|collect|RUNNING|1002", "c3|collect|RUNNING|1003", "c4|collect|RUNNING|1004",
        "t2|Fluss Lake Tiering Service|RUNNING|1005", "d1|sinc-cdc-main|RUNNING|1006",
        "u1|insert-into_fluss_catalog.fluss.my_table|RUNNING|1007", "o1|sinc-orders-main|RUNNING|2",
        "w1|collect|CREATED|1010", "w2|insert-into_fluss_catalog.fluss.my_table|CREATED|1011")


class Cleanup(SincTestCase):
    """Flink's slots and "sinc cleanup" of jobs that do not belong."""

    @classmethod
    def story(cls):
        cls.must("up", "--quiet")
        cls.must("demo", "cdc")
        cls.tidy_doctor = cls.sinc("doctor")
        cls.tidy_cleanup = cls.sinc("cleanup")
        cls.write_extra(*MESS)
        cls.doctor = cls.sinc("doctor")
        cls.dry_run = cls.sinc("cleanup", "--dry-run")
        cls.extra_after_dry_run = cls.fake_text("extra").splitlines()
        cls.no_yes = cls.sinc("cleanup")
        cls.yes = cls.sinc("cleanup", "--yes")
        cls.extra_after_yes = cls.fake_text("extra").splitlines()
        cls.jobs_after_yes = cls.jobs_now()
        cls.tiering_after_yes = os.path.exists(cls.fake("job.tiering"))
        cls.keep_unknown = cls.sinc("cleanup", "--keep", "nope")

    def test_doctor_reports_the_slots_in_use(self):
        self.assertIn("3 of 10 slots in use", self.tidy_doctor.out)

    def test_cleanup_has_nothing_to_do_in_a_tidy_streamhouse(self):
        self.assertIn("Nothing to clean up", self.tidy_cleanup.out)

    def test_doctor_fails_when_jobs_wait_for_a_slot(self):
        self.assertFails(self.doctor)
        self.assertIn("over the limit: 13 jobs want a slot, there are 10, and 2 are waiting", self.doctor.out)

    def test_cleanup_dry_run_lists_what_would_go_and_why(self):
        self.assertIn("Would stop 9, keep 4 (keeping the cdc demo)", self.dry_run.out)
        self.assertIn("a query that was left running", self.dry_run.out)
        self.assertIn("a second copy of the tiering job", self.dry_run.out)
        self.assertIn("belongs to the orders demo, and you keep cdc", self.dry_run.out)

    def test_cleanup_dry_run_stops_nothing(self):
        self.assertEqual(len(self.extra_after_dry_run), 10)

    def test_without_a_yes_cleanup_stops_nothing(self):
        self.assertIn("Nothing was stopped.", self.no_yes.out)

    def test_cleanup_yes_stops_what_does_not_belong(self):
        self.assertIn("stopped 9 jobs, kept 4", self.yes.out)
        self.assertIn("4 of 10 slots in use", self.yes.out)

    def test_your_own_pipeline_is_kept(self):
        self.assertEqual(self.extra_after_yes, ["u1|insert-into_fluss_catalog.fluss.my_table|RUNNING|1007"])

    def test_the_demo_and_the_first_tiering_job_are_kept(self):
        self.assertEqual(self.jobs_after_yes, ["sinc-cdc-main", "sinc-cdc-summary"])
        self.assertTrue(self.tiering_after_yes)

    def test_cleanup_rejects_an_unknown_demo(self):
        self.assertFails(self.keep_unknown)


class DemoHealth(SincTestCase):
    """What a demo needs, how it is doing, and why a job is in trouble."""

    @classmethod
    def story(cls):
        cls.must("up", "--quiet")
        cls.must("demo", "cdc")
        cls.demos = cls.sinc("demos")
        cls.write_extra("r1|sinc-orders-main|RESTARTING|2000")
        cls.restarting = cls.sinc("demos")
        cls.doctor = cls.sinc("doctor")
        cls.write_extra(*("c%d|collect|RUNNING|100%d" % (i, i) for i in range(1, 7)))
        cls.short = cls.sinc("demo", "orders", "--keep")
        cls.must("demo", "stop", "orders")
        os.remove(cls.fake("extra"))

    def test_demos_shows_which_demo_runs_and_the_slots_it_needs(self):
        self.assertLine(r"cdc +.*RUNNING +2 slots", self.demos)

    def test_demos_shows_the_slots_of_a_stopped_demo(self):
        self.assertLine(r"orders +.* 3 slots", self.demos)

    def test_demos_shows_how_many_slots_are_free(self):
        self.assertIn("Flink has 10 slots, 7 are free.", self.demos.out)

    def test_a_demo_with_a_restarting_job_says_why(self):
        self.assertLine(r"orders +.*RESTARTING", self.restarting)
        # the reason is the last cause Flink recorded
        self.assertIn("restarting: Unexpected error code INVALID_COLUMN_PROJECTION while fetching at offset 520", self.restarting.out)

    def test_doctor_names_the_job_in_trouble_and_why(self):
        self.assertIn("Unexpected error code INVALID_COLUMN_PROJECTION", self.doctor.out)

    def test_starting_a_demo_without_enough_slots_warns_and_says_how_to_get_more(self):
        self.assertIn("the orders demo needs about 3 slots and 1 of 10 are free", self.short.out)
        self.assertIn("sinc up --slots 12", self.short.out)


class Slots(SincTestCase):
    """ "sinc up --slots": more Flink task slots."""

    @classmethod
    def story(cls):
        cls.must("up", "--demo", "--quiet")
        cls.must("up", "--slots", "24", "--quiet")
        cls.compose_24 = read(cls.path("docker-compose.yml"))
        cls.config_24 = read(cls.path("config.env"))
        cls.ui_config_24 = read(cls.path("ui", "config.json"))
        cls.must("up", "--quiet")
        cls.compose_later = read(cls.path("docker-compose.yml"))
        cls.doctor = cls.sinc("doctor")
        cls.word = cls.sinc("up", "--slots", "lots")
        cls.too_few = cls.sinc("up", "--slots", "1")
        cls.must("up", "--slots=10", "--quiet")
        cls.compose_10 = read(cls.path("docker-compose.yml"))

    def test_up_slots_sets_flinks_slots(self):
        self.assertIn("taskmanager.numberOfTaskSlots: 24", self.compose_24)

    def test_the_number_of_slots_is_remembered(self):
        self.assertIn("SAVED_SLOTS=24", self.config_24)

    def test_the_web_ui_knows_the_number_of_slots(self):
        self.assertIn('"slots": 24', self.ui_config_24)

    def test_a_later_up_keeps_the_slots(self):
        self.assertIn("taskmanager.numberOfTaskSlots: 24", self.compose_later)

    def test_doctor_counts_against_the_new_number(self):
        self.assertIn("of 24 slots in use", self.doctor.out)

    def test_up_slots_refuses_a_word_and_too_few(self):
        self.assertFails(self.word)
        self.assertFails(self.too_few)

    def test_up_slots_10_goes_back_to_the_default(self):
        self.assertIn("taskmanager.numberOfTaskSlots: 10", self.compose_10)


class NewDemo(SincTestCase):
    """ "sinc demo new": your own demo, from creating it to running it."""

    @classmethod
    def story(cls):
        cls.must("up", "--quiet")
        cls.bad_name = cls.sinc("demo", "new", "Web-Shop")
        cls.taken = cls.sinc("demo", "new", "orders")
        cls.new = cls.sinc("demo", "new", "webshop")
        cls.folder = cls.path("my-demos", "webshop")
        cls.published_after_new = os.listdir(cls.path("ui", "demos"))
        cls.must("up", "--quiet")
        cls.demos = cls.sinc("demos")
        cls.start = cls.sinc("demo", "webshop", "--keep")
        cls.started = os.path.exists(cls.fake("job.sinc-webshop-main"))
        cls.must("demo", "stop", "webshop")
        cls.stopped = not os.path.exists(cls.fake("job.sinc-webshop-main"))
        cls.again = cls.sinc("demo", "new", "webshop")

    def test_demo_new_refuses_a_name_with_a_dash_or_capitals(self):
        self.assertFails(self.bad_name)

    def test_demo_new_refuses_a_name_that_is_taken(self):
        self.assertFails(self.taken)

    def test_demo_new_creates_a_demo(self):
        self.assertIn("created in " + self.folder, self.new.out)

    def test_its_files_carry_the_name_not_the_placeholder(self):
        self.assertIn("sinc-webshop-main", read(os.path.join(self.folder, "demo.sql.tmpl")))
        for dirpath, _dirs, files in os.walk(self.folder):
            for name in files:
                text = read(os.path.join(dirpath, name))
                self.assertNotIn("__NAME__", text, name)
                self.assertNotIn("__TITLE__", text, name)

    def test_demo_new_tells_you_to_open_a_coding_agent_there(self):
        self.assertIn("open the agent in this folder", self.new.out)
        # quoted, for paths with spaces
        self.assertIn('cd "%s"' % self.folder, self.new.out)

    def test_it_writes_what_a_coding_agent_needs(self):
        src = read(os.path.join(ROOT, "share", "skills", "create-a-sinc-demo", "SKILL.md"))
        a = read(os.path.join(self.folder, "AGENTS.md"))
        self.assertIn("sinc demo webshop", a)
        self.assertIn("create-a-sinc-demo", a)
        self.assertNotIn("__NAME__", a)
        self.assertEqual(read(os.path.join(self.folder, "CLAUDE.md")).splitlines()[-1], "@AGENTS.md")
        for w in (".agents", ".claude"):
            with self.subTest(folder=w):
                f = os.path.join(self.folder, w, "skills", "create-a-sinc-demo", "SKILL.md")
                self.assertFalse(os.path.islink(f))
                self.assertFalse(os.path.islink(os.path.dirname(os.path.dirname(f))))
                c = read(f)
                self.assertTrue(c.startswith("---"))
                self.assertEqual(re.sub(r"\n<!-- Written by sinc\. .*-->\n", "", c, count=1), src)

    def test_the_agent_files_are_not_published_to_the_workbench(self):
        for name in self.published_after_new:
            self.assertNotRegex(name.lower(), "agents|claude|skill")

    def test_it_is_published_to_the_workbench(self):
        d = load_json(self.path("ui", "demos", "webshop.json"))
        idx = load_json(self.path("ui", "demos", "index.json"))
        sql = read(self.path("ui", "demos", "webshop.sql"))
        self.assertIn("webshop", idx)
        self.assertEqual(d["title"], "Webshop")
        self.assertEqual(d["marker"], "sinc-webshop-main")
        for j in d["jobs"]:
            self.assertIn("'pipeline.name' = '%s'" % j, sql)
        self.assertEqual([c["stage"] for c in d["cells"] if c.get("stage")], STAGES)
        self.assertNotIn("@@", sql)

    def test_demos_lists_your_demo(self):
        self.assertLine(r"webshop +.* 2 slots", self.demos)

    def test_your_demo_starts_and_stops_like_any_other(self):
        self.assertWorks(self.start)
        self.assertTrue(self.started)
        self.assertTrue(self.stopped)

    def test_demo_new_does_not_overwrite_a_demo(self):
        self.assertFails(self.again)


class DemoFolderUpkeep(SincTestCase):
    """ "sinc up" keeps the agent files in your demo folder up to date, and only those."""

    @classmethod
    def story(cls):
        cls.must("up", "--quiet")
        cls.must("demo", "new", "webshop")
        folder = cls.folder = cls.path("my-demos", "webshop")
        cls.skill = os.path.join(folder, ".claude", "skills", "create-a-sinc-demo", "SKILL.md")
        for f in (cls.skill, os.path.join(folder, "AGENTS.md")):
            with open(f, "w", encoding="utf-8") as out:
                out.write("stale\n")
        cls.must("up", "--quiet")
        cls.agents_after_up = read(os.path.join(folder, "AGENTS.md"))
        cls.skill_after_up = read(cls.skill)
        # A link where sinc writes is replaced, never followed out of the demo folder.
        outside = cls.outside = os.path.join(cls.work, "outside")
        os.makedirs(os.path.join(outside, "skills", "create-a-sinc-demo"))
        for f in (os.path.join(outside, "skills", "create-a-sinc-demo", "SKILL.md"), os.path.join(outside, "notes.md")):
            with open(f, "w", encoding="utf-8") as out:
                out.write("mine\n")
        shutil.rmtree(os.path.join(folder, ".claude"))
        os.remove(os.path.join(folder, "AGENTS.md"))
        os.symlink(outside, os.path.join(folder, ".claude"))
        os.symlink(os.path.join(outside, "notes.md"), os.path.join(folder, "AGENTS.md"))
        cls.must("up", "--quiet")

    def test_up_brings_the_agent_files_up_to_date(self):
        self.assertNotIn("stale", self.agents_after_up.splitlines())
        self.assertNotIn("stale", self.skill_after_up.splitlines())

    def test_up_leaves_the_demos_own_files_alone(self):
        self.assertIn("sinc-webshop-main", read(os.path.join(self.folder, "demo.sql.tmpl")))

    def test_up_does_not_write_through_links_in_a_demo_folder(self):
        self.assertEqual(read(os.path.join(self.outside, "skills", "create-a-sinc-demo", "SKILL.md")), "mine\n")
        self.assertEqual(read(os.path.join(self.outside, "notes.md")), "mine\n")

    def test_and_puts_its_own_files_in_their_place(self):
        self.assertFalse(os.path.islink(os.path.join(self.folder, ".claude")))
        self.assertFalse(os.path.islink(os.path.join(self.folder, "AGENTS.md")))
        self.assertIn("create-a-sinc-demo", read(self.skill))
        self.assertIn("sinc demo webshop", read(os.path.join(self.folder, "AGENTS.md")))


def make_bundle(path, folder, *names):
    """A tar.gz of names in folder, as sinc share writes it. Links are stored as links."""
    with tarfile.open(path, "w:gz") as tar:
        for name in names:
            tar.add(os.path.join(folder, name), arcname=name)


class LoadConnectShare(SincTestCase):
    """Your own data: "sinc load", "sinc connect kafka", "sinc share" and "sinc import"."""

    @classmethod
    def story(cls):
        cls.must("up", "--quiet")
        csv = os.path.join(cls.work, "My Orders.csv")
        with open(csv, "w", encoding="utf-8") as f:
            f.write("Order ID,Customer Name,amount,2nd col\n1,Ada,10.5,x\n2,Jonas,7,y\n")
        cls.load = cls.sinc("load", csv, "--key", "Order ID")
        cls.load_sql = read(cls.path("pipelines", "load_my_orders.sql"))
        cls.bad_key = cls.sinc("load", csv, "--key", "nope")
        cls.missing = cls.sinc("load", "/no/such.csv")
        cls.kafka = cls.sinc("connect", "kafka", "--brokers", "host.docker.internal:9092", "--topic", "web.events")
        cls.quotes = cls.sinc("connect", "kafka", "--brokers", "x'y", "--topic", "t")
        cls.topic_break = cls.sinc("connect", "kafka", "--brokers", "h:9092", "--topic", "t'\nDROP TABLE x;\n")
        # A line break in a CSV file name would end the SQL comment it was written into.
        sneaky = os.path.join(cls.work, "sneaky\nDROP TABLE my_orders;\n.csv")
        with open(sneaky, "w", encoding="utf-8") as f:
            f.write("a\n1\n")
        cls.sneaky = cls.sinc("load", sneaky)
        cls.table_break = cls.sinc("load", csv, "--table", "Tab\nDROP TABLE my_orders;")

        # On macOS, tar puts a file's extended attributes in the bundle as a ._ file.
        # Give a pipeline one, as macOS does to many files, so the test means something there.
        if shutil.which("xattr"):
            subprocess.run(["xattr", "-w", "com.example.sinc-test", "1", cls.path("pipelines", "load_my_orders.sql")],
                           check=True)
        cls.share = cls.sinc("share", "bundle.tar.gz", cwd=cls.work)
        cls.bundle = os.path.join(cls.work, "bundle.tar.gz")
        cls.no_terminal = cls.sinc("import", cls.bundle)
        cls.imported = cls.sinc("import", "--yes", cls.bundle)

        def folder(name, files):
            base = os.path.join(cls.work, name)
            for rel, content in files.items():
                os.makedirs(os.path.dirname(os.path.join(base, rel)), exist_ok=True)
                if content is None:
                    os.symlink("/etc/hosts", os.path.join(base, rel))
                else:
                    with open(os.path.join(base, rel), "w", encoding="utf-8") as f:
                        f.write(content)
            return base

        make_bundle(os.path.join(cls.work, "evil.tar.gz"), folder("evil", {"other/file": "x\n"}), "other")
        cls.unexpected = cls.sinc("import", "--yes", os.path.join(cls.work, "evil.tar.gz"))
        make_bundle(os.path.join(cls.work, "linky.tar.gz"), folder("linky", {"pipelines/evil.sql": None}), "pipelines")
        cls.linky = cls.sinc("import", "--yes", os.path.join(cls.work, "linky.tar.gz"))
        make_bundle(os.path.join(cls.work, "one.tar.gz"), folder("one", {"pipelines/from_bundle.sql": "SELECT 1;\n"}), "pipelines")
        cls.one = cls.sinc("import", "--yes", os.path.join(cls.work, "one.tar.gz"))
        make_bundle(os.path.join(cls.work, "codes.tar.gz"),
                    folder("codes", {"data/x\x1b[2K.csv": "1\n", "data/y\ndata/z.csv": "2\n"}), "data")
        cls.codes = cls.sinc("import", "--yes", os.path.join(cls.work, "codes.tar.gz"))

        # At a terminal, sinc asks. The SQL can't hide a line with terminal codes.
        make_bundle(os.path.join(cls.work, "asked.tar.gz"),
                    folder("asked", {"pipelines/asked.sql": "SELECT 3;\n-- hidden\x1b[1A\x1b[2K\rSELECT 4;\n"}),
                    "pipelines")
        cls.said_no = cls.sinc("import", os.path.join(cls.work, "asked.tar.gz"), answer="n")
        cls.after_no = os.path.exists(cls.path("pipelines", "asked.sql"))
        cls.said_yes = cls.sinc("import", os.path.join(cls.work, "asked.tar.gz"), answer="y")

        # A bundle that would replace a pipeline of yours, one that runs again on every "sinc start".
        cls.mine = read(cls.path("pipelines", "kafka_web_events.sql"))
        make_bundle(os.path.join(cls.work, "clash.tar.gz"),
                    folder("clash", {"pipelines/kafka_web_events.sql": "SELECT 'not yours';\n"}), "pipelines")
        cls.clash = cls.sinc("import", "--yes", os.path.join(cls.work, "clash.tar.gz"))
        cls.after_clash = read(cls.path("pipelines", "kafka_web_events.sql"))
        cls.forced = cls.sinc("import", "--yes", "--force", os.path.join(cls.work, "clash.tar.gz"))
        cls.after_force = read(cls.path("pipelines", "kafka_web_events.sql"))

        # Bundles that try to write outside ~/.sinc. Each runs with --yes --force, with
        # its own TMPDIR, so the test can see that sinc removes its staging folder.
        cls.outside = os.path.join(cls.work, "outside")
        os.mkdir(cls.outside)

        def tricky(name, members, tmpname=None):
            path = os.path.join(cls.work, name + ".tar.gz")
            with tarfile.open(path, "w:gz") as tar:
                for member, data in members:
                    if data is not None:
                        member.size = len(data)
                    tar.addfile(member, io.BytesIO(data) if data is not None else None)
            tmp = os.path.join(cls.work, tmpname or "tmp-" + name)
            os.mkdir(tmp)
            return cls.sinc("import", "--yes", "--force", path, TMPDIR=tmp), tmp

        def member(name, kind=tarfile.REGTYPE, link=""):
            m = tarfile.TarInfo(name)
            m.type, m.linkname, m.mode = kind, link, 0o755 if kind == tarfile.DIRTYPE else 0o644
            return m

        # A link to a folder, then a file "inside" it: tar must never unpack it.
        cls.symdir, cls.symdir_tmp = tricky("symdir", [
            (member("data", tarfile.DIRTYPE), None),
            (member("data/link", tarfile.SYMTYPE, cls.outside), None),
            (member("data/link/pwned.csv"), b"pwned\n")])
        cls.hardlink, cls.hardlink_tmp = tricky("hardlink", [
            (member("data/a.csv"), b"1\n"), (member("data/b.csv", tarfile.LNKTYPE, "data/a.csv"), None)])
        # A link you (or something else) made inside ~/.sinc: sinc doesn't write through it.
        os.symlink(cls.outside, cls.path("data", "linked"))
        cls.through_link, cls.through_link_tmp = tricky("throughlink", [(member("data/linked/x.csv"), b"1\n")])
        # A folder where the bundle has a file.
        os.mkdir(cls.path("data", "folder.csv"))
        cls.on_folder, cls.on_folder_tmp = tricky("onfolder", [(member("data/folder.csv"), b"1\n")])
        # The same, with an apostrophe in TMPDIR: the clean-up must still work.
        cls.quote_tmp, cls.quote_tmp_tmp = tricky("onfolder", [(member("data/folder.csv"), b"1\n")], "tmp-it's")
        # sinc shows and runs only the .sql files right in pipelines/.
        cls.nested, cls.nested_tmp = tricky("nested", [
            (member("pipelines/team", tarfile.DIRTYPE), None), (member("pipelines/team/report.sql"), b"SELECT 1;\n")])

    def test_load_turns_a_csv_into_a_table(self):
        self.assertIn("Table my_orders", self.load.out)

    def test_load_strips_the_header_row(self):
        self.assertEqual(len(read(self.path("data", "my_orders.csv")).splitlines()), 2)

    def test_load_guesses_the_column_types(self):
        self.assertIn("`order_id` BIGINT NOT NULL", self.load_sql)   # whole numbers
        self.assertIn("`amount` DOUBLE", self.load_sql)              # decimals
        self.assertIn("`customer_name` STRING", self.load_sql)       # text

    def test_load_fixes_column_names_that_start_with_a_digit(self):
        self.assertIn("`c_2nd_col` STRING", self.load_sql)

    def test_load_declares_the_key(self):
        self.assertIn("PRIMARY KEY (`order_id`) NOT ENFORCED", self.load_sql)

    def test_load_rejects_a_key_that_is_not_a_column(self):
        self.assertFails(self.bad_key)

    def test_load_rejects_a_missing_file(self):
        self.assertFails(self.missing)

    def test_pipeline_sql_is_published_for_the_activity_view(self):
        self.assertGreater(os.path.getsize(self.path("ui", "pipelines", "load_my_orders.sql")), 0)

    def test_connect_kafka_creates_a_table_for_the_topic(self):
        self.assertIn("Table web_events", self.kafka.out)
        self.assertIn("'topic' = 'web.events'", self.mine)   # read before a bundle replaced it

    def test_connect_kafka_rejects_quotes(self):
        self.assertFails(self.quotes)

    def test_connect_kafka_rejects_a_line_break(self):
        self.assertFails(self.topic_break)
        self.assertEqual(glob.glob(self.path("pipelines", "kafka_t*")), [])

    def test_load_keeps_the_file_name_out_of_the_sql(self):
        self.assertNotIn("My Orders", self.load_sql)

    def test_load_refuses_a_file_name_with_a_line_break(self):
        self.assertFails(self.sneaky)
        self.assertIn("line break", self.sneaky.out)
        self.assertEqual(glob.glob(self.path("pipelines", "load_sneaky*")), [])
        self.assertNotIn("DROP", "".join(read(f) for f in glob.glob(self.path("pipelines", "*.sql"))))

    def test_load_table_names_keep_only_letters_digits_and_underscores(self):
        self.assertWorks(self.table_break)
        self.assertTrue(os.path.exists(self.path("pipelines", "load_tab_drop_table_my_orders.sql")))

    def test_share_writes_a_bundle_with_pipelines_and_data(self):
        self.assertGreater(os.path.getsize(self.bundle), 0, self.share.out)
        with tarfile.open(self.bundle) as tar:
            names = tar.getnames()
        self.assertTrue(any("pipelines/load_my_orders.sql" in n for n in names), names)
        self.assertTrue(any("data/my_orders.csv" in n for n in names), names)

    def test_share_bundles_no_macos_metadata_files(self):
        with tarfile.open(self.bundle) as tar:
            names = tar.getnames()
        self.assertEqual([n for n in names if os.path.basename(n).startswith("._")], [])

    def test_import_runs_a_bundle(self):
        self.assertWorks(self.imported)
        self.assertIn("load_my_orders", self.imported.out)

    def test_import_shows_the_sql_it_will_run(self):
        self.assertIn("pipelines/load_my_orders.sql: sinc runs this SQL", self.no_terminal.out)
        self.assertIn("CREATE TEMPORARY TABLE `csv_my_orders`", self.no_terminal.out)

    def test_import_without_a_terminal_needs_yes(self):
        self.assertFails(self.no_terminal)
        self.assertIn("sinc import --yes", self.no_terminal.out)
        self.assertNotIn("started", self.no_terminal.out)

    def test_import_says_which_files_are_new_and_which_are_the_same(self):
        self.assertLine(r"pipelines/load_my_orders\.sql +same as yours", self.imported)
        self.assertLine(r"pipelines/from_bundle\.sql +new", self.one)

    def assertRefusedCleanly(self, run, tmp, says):
        self.assertFails(run)
        self.assertIn(says, run.out)
        self.assertNotIn("Traceback", run.out)
        self.assertEqual(os.listdir(tmp), [], "sinc left its staging folder behind")
        self.assertEqual(os.listdir(self.outside), [])

    def test_import_refuses_links_before_unpacking(self):
        self.assertRefusedCleanly(self.symdir, self.symdir_tmp, "it holds a link or another special file")
        self.assertRefusedCleanly(self.hardlink, self.hardlink_tmp, "it holds a link or another special file")

    def test_import_does_not_write_through_a_link_in_your_folders(self):
        self.assertRefusedCleanly(self.through_link, self.through_link_tmp, "data/linked in ")
        self.assertIn("is a link", self.through_link.out)

    def test_import_stops_at_a_folder_where_the_bundle_has_a_file(self):
        self.assertRefusedCleanly(self.on_folder, self.on_folder_tmp, "data/folder.csv in ")
        self.assertTrue(os.path.isdir(self.path("data", "folder.csv")))

    def test_import_cleans_up_with_an_apostrophe_in_tmpdir(self):
        self.assertRefusedCleanly(self.quote_tmp, self.quote_tmp_tmp, "data/folder.csv in ")

    def test_import_refuses_pipelines_in_a_folder(self):
        self.assertRefusedCleanly(self.nested, self.nested_tmp, "is in a folder inside pipelines/")
        self.assertFalse(os.path.exists(self.path("pipelines", "team")))

    def test_import_refuses_control_characters_in_file_names(self):
        self.assertFails(self.codes)
        self.assertNotIn("\x1b", self.codes.out)
        self.assertEqual(glob.glob(self.path("data", "[xyz]*")), [])

    def test_import_at_a_terminal_asks_first(self):
        self.assertIn("[y/N]", self.said_no.out)
        self.assertIn("Nothing was imported.", self.said_no.out)
        self.assertFalse(self.after_no)
        self.assertWorks(self.said_yes)
        self.assertIn("asked", self.said_yes.out)
        self.assertTrue(os.path.exists(self.path("pipelines", "asked.sql")))

    def test_import_shows_terminal_codes_in_the_sql_as_question_marks(self):
        self.assertNotIn("\x1b", self.said_no.out)
        self.assertIn("-- hidden?[1A?[2K?SELECT 4;", self.said_no.out)

    def test_import_does_not_replace_your_pipeline(self):
        self.assertFails(self.clash)
        self.assertLine(r"pipelines/kafka_web_events\.sql +replaces yours", self.clash)
        self.assertIn("sinc import --force", self.clash.out)
        self.assertEqual(self.after_clash, self.mine)

    def test_import_force_replaces_your_pipeline(self):
        self.assertWorks(self.forced)
        self.assertEqual(self.after_force, "SELECT 'not yours';\n")

    def test_import_refuses_unexpected_files(self):
        self.assertFails(self.unexpected)

    def test_import_refuses_a_bundle_with_a_link(self):
        self.assertFails(self.linky)
        self.assertFalse(os.path.lexists(self.path("pipelines", "evil.sql")))

    def test_import_starts_only_the_bundles_own_pipelines(self):
        self.assertIn("from_bundle", self.one.out)
        self.assertNotIn("load_my_orders", self.one.out)


class PauseAndRemove(SincTestCase):
    """ "sinc break", "sinc stop" and "sinc start", then "sinc down" and "sinc uninstall"."""

    @classmethod
    def story(cls):
        cls.must("up", "--quiet")
        cls.must("demo", "cdc")
        cls.must("connect", "kafka", "--brokers", "host.docker.internal:9092", "--topic", "web.events")
        cls.broken = cls.sinc("break", "flink")
        cls.stop = cls.sinc("stop")
        cls.active_after_stop = read(cls.path("state", "active")).splitlines()
        cls.paused_doctor = cls.sinc("doctor")
        cls.start = cls.sinc("start")
        cls.start_again = cls.sinc("start")
        cls.doctor = cls.sinc("doctor")
        cls.down = cls.sinc("down")
        cls.pipeline_after_down = os.path.exists(cls.path("pipelines", "kafka_web_events.sql"))
        # A release sinc removes itself on uninstall, so uninstall with a copy of it.
        # A sinc in a source checkout (share/ next to it) leaves itself alone.
        cls.release = not os.path.isdir(os.path.join(os.path.dirname(os.path.abspath(SINC)), "share", "demos"))
        cls.program = SINC
        if cls.release:
            cls.program = os.path.join(cls.work, "sinc")
            shutil.copy2(SINC, cls.program)
        cls.uninstall = cls.sinc("uninstall", "--yes", program=cls.program)

    def test_break_kills_and_recovers(self):
        self.assertIn("running again", self.broken.out)

    def test_stop_pauses_and_says_how_to_continue(self):
        self.assertIn("Continue with: sinc start", self.stop.out)

    def test_stop_remembers_the_demo_that_was_running(self):
        self.assertIn("cdc", self.active_after_stop)

    def test_doctor_fails_while_paused(self):
        self.assertFails(self.paused_doctor)

    def test_start_brings_the_streamhouse_back(self):
        self.assertIn("Streamhouse is back.", self.start.out)

    def test_start_restarts_the_demo_that_was_running(self):
        self.assertIn("Demo: cdc", self.start.out)

    def test_start_reconnects_kafka_pipelines(self):
        self.assertIn("kafka_web_events", self.start.out)

    def test_start_without_a_pause_is_refused(self):
        self.assertFails(self.start_again)

    def test_doctor_is_green_again_after_start(self):
        self.assertWorks(self.doctor)

    def test_down_removes_the_streamhouse_and_keeps_your_pipelines(self):
        self.assertIn("Gone", self.down.out)
        self.assertTrue(self.pipeline_after_down)

    def test_uninstall_removes_the_sinc_folder(self):
        self.assertWorks(self.uninstall)
        self.assertFalse(os.path.exists(self.home))

    def test_uninstall_removes_a_release_sinc_itself(self):
        if not self.release:
            self.skipTest("sinc in a source checkout keeps itself; set SINC_UNDER_TEST=dist/sinc")
        self.assertFalse(os.path.exists(self.program))

    def test_uninstall_keeps_the_sinc_of_a_source_checkout(self):
        if self.release:
            self.skipTest("only for sinc in a source checkout")
        self.assertTrue(os.path.exists(self.program))


class JarPins(SincTestCase):
    """The jars Flink and Fluss load: pinned by SHA-256, checked on every start, mounted read-only."""

    KAFKA = "flink-sql-connector-kafka-3.3.0-1.20.jar"

    @classmethod
    def change(cls):
        with open(cls.path("lib", cls.KAFKA), "w", encoding="utf-8") as f:
            f.write("changed by a container\n")

    @classmethod
    def jar(cls):
        try:
            with open(cls.path("lib", cls.KAFKA), "rb") as f:
                return f.read()
        except FileNotFoundError:
            return None

    @classmethod
    def story(cls):
        # The real sinc pins the real jars' hashes, so it refuses the stand-in jar.
        cls.real = cls.sinc("up", "--quiet", program=SINC)
        cls.real_log = read(cls.path("logs", "up.log"))
        cls.real_jars = sorted(os.listdir(cls.path("lib")))

        cls.must("up", "--quiet")
        cls.compose = yaml.safe_load(read(cls.path("docker-compose.yml")))
        cls.change()
        cls.again = cls.sinc("up", "--quiet")
        cls.again_jar = cls.jar()

        open(cls.fake("bad-jar"), "w").close()
        cls.change()
        cls.refused = cls.sinc("up", "--quiet")
        cls.refused_jar = cls.jar()
        os.remove(cls.fake("bad-jar"))

        cls.must("up", "--quiet")
        cls.must("stop")
        open(cls.fake("bad-jar"), "w").close()
        cls.change()
        cls.start_refused = cls.sinc("start")
        os.remove(cls.fake("bad-jar"))
        cls.start = cls.sinc("start")
        cls.start_jar = cls.jar()

    def test_sinc_pins_a_sha256_for_each_jar(self):
        self.assertEqual(len(JAR_PIN.findall(read(SINC))), 2)

    def test_the_real_sinc_refuses_a_jar_that_does_not_match(self):
        self.assertFails(self.real)
        self.assertIn("Refusing paimon-s3-2.0.0.jar: its SHA-256 is", self.real_log)
        # On the screen, not only in the log, with what to do next.
        self.assertIn("sinc: Refusing paimon-s3-2.0.0.jar: its SHA-256 is", self.real.out)
        self.assertIn("Check your network or proxy, then run: sinc up. If it keeps happening, "
                      "report it at https://github.com/sinchronia/sinchronia-cli/issues", self.real.out)
        self.assertNotIn(self.KAFKA, self.real_jars)
        self.assertNotIn("paimon-s3-2.0.0.jar", self.real_jars)

    def test_up_downloads_a_changed_jar_again(self):
        self.assertWorks(self.again)
        self.assertEqual(self.again_jar, STANDIN_JAR)

    def test_up_says_running_containers_need_a_restart_for_a_new_jar(self):
        # A running container keeps the jar file it mounted when it started.
        self.assertIn("The running containers use it after: sinc stop, then sinc start", self.again.out)
        self.assertNotIn("sinc stop, then sinc start", self.start.out)

    def test_up_refuses_a_jar_that_still_does_not_match(self):
        self.assertFails(self.refused)
        self.assertIsNone(self.refused_jar)
        self.assertIn("Refusing " + self.KAFKA, read(self.path("logs", "up.log")))
        self.assertIn("sinc: Refusing " + self.KAFKA, self.refused.out)
        self.assertIn("then run: sinc up.", self.refused.out)

    def test_start_checks_the_jars_again(self):
        self.assertFails(self.start_refused)
        self.assertIn("sinc: Refusing " + self.KAFKA, self.start_refused.out)
        self.assertIn("then run: sinc start.", self.start_refused.out)
        self.assertWorks(self.start)
        self.assertEqual(self.start_jar, STANDIN_JAR)

    def test_containers_mount_host_files_read_only(self):
        mounts = [(name, v) for name, service in self.compose["services"].items()
                  for v in service.get("volumes", []) if v.startswith("./")]
        self.assertIn(("taskmanager", "./data:/opt/sinc/data:ro"), mounts)
        self.assertEqual([m for m in mounts if not m[1].endswith(":ro")], [])


if __name__ == "__main__":
    unittest.main()
