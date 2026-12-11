# SPDX-License-Identifier: Apache-2.0
"""The licence rule: every file says its licence at the top, so a new file without one fails CI.

Every file that can hold a comment starts with the line
"SPDX-License-Identifier: Apache-2.0" as a comment in its own syntax, after a
shebang or <!doctype html> if it has one. A skill (SKILL.md) instead has
"license: Apache-2.0" in its frontmatter, because the frontmatter must come
first. OUT lists what is left out and why. LICENSE and NOTICE cover those.

The files sinc writes for the user carry it too: a new demo starts as a copy
of sinc's template, and the pipelines "sinc load" and "sinc connect kafka"
write are mostly sinc's session SQL, so each starts with the line, once.

    python3 -m unittest -v tests.test_licences
"""
import os
import re
import subprocess
import unittest

from tests.test_cli import ROOT, SincTestCase, read

SPDX = "SPDX-License-Identifier: Apache-2.0"
# The line as a whole comment, in each syntax the repository uses.
SPDX_LINE = re.compile(r"^(?:(?:#|--|//) %s|<!-- %s -->)$" % (re.escape(SPDX), re.escape(SPDX)))
# Lines that must stay first, so the licence comes right after them.
FIRST = re.compile(r"^(?:#!|<!doctype html>$)")


def licence_line(lines):
    """The index of the SPDX comment line, where the rule wants it, or None."""
    i = 1 if lines and FIRST.match(lines[0]) else 0
    return i if len(lines) > i and SPDX_LINE.match(lines[i].rstrip("\r\n")) else None


def frontmatter(text):
    """The frontmatter of a Markdown file, or None if it has no closed block at the top."""
    m = re.match(r"---\n(.*?\n)---\n", text, re.S)
    return m.group(1) if m else None


class SourceFiles(unittest.TestCase):
    """Every file in the checkout carries its licence, or is on the out-list with a reason."""

    OUT = [
        (r"^(LICENSE|NOTICE)$", "the licence texts themselves"),
        (r"^VERSION$", "holds only the version number, which scripts read as is"),
        (r"\.(json|csv)$", "JSON and CSV cannot hold a comment"),
        (r"\.svg$", "images; the logos are trademarks, not code"),
        (r"^share/ui/fonts/", "the Geist fonts and their licence, under the SIL Open Font License 1.1"),
    ]

    @classmethod
    def setUpClass(cls):
        # Tracked files plus new ones not yet added (and not ignored), so a new file is caught before it is committed.
        try:
            out = subprocess.run(["git", "ls-files", "--cached", "--others", "--exclude-standard"], cwd=ROOT,
                                 capture_output=True, text=True, check=True).stdout
        except (OSError, subprocess.CalledProcessError):
            raise unittest.SkipTest("not a git checkout")
        # isfile follows a symlink, so a symlinked file is checked by what it points to. Folders are left out.
        cls.files = sorted(f for f in out.splitlines() if os.path.isfile(os.path.join(ROOT, f)))
        cls.skills = [f for f in cls.files if os.path.basename(f) == "SKILL.md"]

    @classmethod
    def left_out(cls, f):
        return any(re.search(pattern, f) for pattern, _why in cls.OUT)

    def test_every_file_starts_with_the_spdx_line(self):
        missing = []
        for f in self.files:
            if self.left_out(f) or f in self.skills:
                continue
            with open(os.path.join(ROOT, f), encoding="utf-8") as fh:
                head = [fh.readline() for _ in range(2)]
            if licence_line(head) is None:
                missing.append(f)
        self.assertEqual(missing, [], "Start these files with the comment line '%s' (after a shebang or "
                         "<!doctype html>), or add them to SourceFiles.OUT in tests/test_licences.py "
                         "with the reason." % SPDX)

    def test_every_skill_has_a_license_field_in_its_frontmatter(self):
        self.assertTrue(self.skills)
        for f in self.skills:
            with self.subTest(skill=f):
                meta = frontmatter(read(os.path.join(ROOT, f)))
                self.assertIsNotNone(meta, "the frontmatter must come first, between two --- lines")
                self.assertRegex(meta, re.compile(r"^license: Apache-2\.0$", re.M))

    def test_the_web_ui_still_starts_with_its_doctype(self):
        # A comment before <!doctype html> would put browsers in quirks mode.
        self.assertEqual(read(os.path.join(ROOT, "share", "ui", "index.html")).splitlines()[0], "<!doctype html>")

    def test_the_rule_reads_only_whole_comment_lines(self):
        self.assertEqual(licence_line(["#!/usr/bin/env bash\n", "# %s\n" % SPDX]), 1)
        self.assertEqual(licence_line(["<!doctype html>\n", "<!-- %s -->\n" % SPDX]), 1)
        self.assertEqual(licence_line(["-- %s\n" % SPDX]), 0)
        self.assertIsNone(licence_line(['x = "%s"\n' % SPDX]))      # in a string, not a comment
        self.assertIsNone(licence_line(["%s\n" % SPDX]))            # a bare line
        self.assertIsNone(licence_line(["# a title\n", "# %s\n" % SPDX]))   # not at the top
        self.assertIsNone(frontmatter("---\nname: x\nlicense: Apache-2.0\n"))   # never closed


class FilesSincWrites(SincTestCase):
    """What sinc writes for you starts with the line: your new demo and your pipelines."""

    @classmethod
    def story(cls):
        cls.must("up", "--quiet")
        cls.must("demo", "new", "webshop")
        cls.demo = cls.path("my-demos", "webshop")
        csv = os.path.join(cls.work, "orders.csv")
        with open(csv, "w", encoding="utf-8") as f:
            f.write("order_id,amount\n1,10.5\n")
        cls.must("load", csv, "--key", "order_id")
        cls.must("connect", "kafka", "--brokers", "host.docker.internal:9092", "--topic", "web.events")

    def test_a_new_demo_starts_with_the_line(self):
        for name in ("AGENTS.md", "CLAUDE.md", "demo.env", "demo.sql.tmpl", "peek.sql"):
            with self.subTest(file=name):
                self.assertIsNotNone(licence_line(read(os.path.join(self.demo, name)).splitlines(True)[:2]))

    def test_pipelines_written_for_the_user_start_with_the_line_once(self):
        # The session SQL pasted into them has its own line; only the one at the top stays.
        for name in ("load_orders.sql", "kafka_web_events.sql"):
            with self.subTest(file=name):
                text = read(self.path("pipelines", name))
                self.assertIsNotNone(licence_line(text.splitlines(True)[:2]))
                self.assertEqual(text.count(SPDX), 1)


if __name__ == "__main__":
    unittest.main()
