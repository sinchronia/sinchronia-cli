# SPDX-License-Identifier: Apache-2.0
"""Tests for install.sh, the one-line installer, without the network or Docker.

The class builds the release files (scripts/build.sh) into a temporary folder
and installs from there through SINC_DOWNLOAD_BASE=file://..., the way a
download from a GitHub release works. It runs install.sh with sh, as the
one-line install does: dash on Ubuntu, bash 3.2 on macOS.

A stand-in "docker" comes first on PATH and fails if anything calls it, so a
broken --no-start can never start a real Streamhouse on the machine running
the tests.

    python3 -m unittest -v tests.test_install
"""
import os
import shutil
import subprocess
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
VERSION = open(os.path.join(ROOT, "VERSION")).read().strip()

DOCKER_STAND_IN = """#!/bin/sh
# A stand-in for docker in tests/test_install.py: the installer must not run it.
echo "docker $*" >> "$DOCKER_LOG"
echo "tests/test_install.py: the installer ran docker $*" >&2
exit 1
"""


class Install(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="sinc-install-test.")
        cls.dist = os.path.join(cls.tmp, "dist")
        stand_ins = os.path.join(cls.tmp, "stand-ins")
        os.makedirs(stand_ins)
        docker = os.path.join(stand_ins, "docker")
        with open(docker, "w") as f:
            f.write(DOCKER_STAND_IN)
        os.chmod(docker, 0o755)

        # Settings from your own shell, such as SINC_VERSION, must not change the results.
        env = {k: v for k, v in os.environ.items() if not k.startswith("SINC_")}
        home = os.path.join(cls.tmp, "home")
        os.makedirs(home)
        env.update(HOME=home, SINC_HOME=os.path.join(home, ".sinc"),
                   DOCKER_LOG=os.path.join(cls.tmp, "build-docker.log"), NO_COLOR="1", PATH=stand_ins + os.pathsep + env.get("PATH", ""))
        cls.env = env

        build = subprocess.run(["bash", os.path.join(ROOT, "scripts", "build.sh")],
                               env=dict(env, SINC_DIST_DIR=cls.dist),
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=120)
        if build.returncode != 0:
            shutil.rmtree(cls.tmp, ignore_errors=True)
            raise AssertionError("scripts/build.sh failed:\n" + build.stdout)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def setUp(self):
        # Each test has its own log of docker calls, and its own environment.
        self.work = tempfile.mkdtemp(dir=self.tmp)
        self.docker_log = os.path.join(self.work, "docker.log")
        self.env = dict(self.env, DOCKER_LOG=self.docker_log)

    def install(self, dist, *args, stdin_script=False, **extra_env):
        """Runs dist/install.sh with sh: as a file with flags, or from stdin like `curl ... | sh`."""
        script = os.path.join(dist, "install.sh")
        env = dict(self.env, SINC_DOWNLOAD_BASE="file://" + dist, **extra_env)
        # The working folder is empty: no sinc or share/ next to anything.
        cwd = tempfile.mkdtemp(dir=self.work)
        if stdin_script:
            with open(script) as f:
                result = subprocess.run(["sh", "-s", "--", *args], stdin=f, env=env, cwd=cwd,
                                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=120)
        else:
            result = subprocess.run(["sh", script, *args], stdin=subprocess.DEVNULL, env=env, cwd=cwd,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=120)
        return result

    def new_bin(self):
        return os.path.join(tempfile.mkdtemp(dir=self.tmp), "bin")

    def assertNoDocker(self):
        if os.path.exists(self.docker_log):
            self.fail("The installer ran docker:\n" + open(self.docker_log).read())

    def assertInstalled(self, result, bin_dir):
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("checksum verified", result.stdout)
        self.assertNotIn("from this folder", result.stdout)
        self.assertIn("Start your Streamhouse with: sinc up --demo", result.stdout)
        self.assertNoDocker()
        sinc = os.path.join(bin_dir, "sinc")
        self.assertTrue(os.access(sinc, os.X_OK), "%s is missing or not executable" % sinc)
        version = subprocess.run([sinc, "version"], env=self.env, stdout=subprocess.PIPE,
                                 stderr=subprocess.STDOUT, text=True, timeout=60)
        self.assertEqual(version.returncode, 0, version.stdout)
        self.assertEqual(version.stdout.splitlines()[0].split(), ["sinc", VERSION])
        return sinc

    def test_install_with_flags(self):
        bin_dir = self.new_bin()
        result = self.install(self.dist, "--bin-dir", bin_dir, "--no-start")
        sinc = self.assertInstalled(result, bin_dir)
        self.assertIn("Installed sinc %s to %s" % (VERSION, sinc), result.stdout)
        self.assertIn("is not on your PATH", result.stdout)
        # The installed file carries share/: it unpacks it and lists the demos, without Docker.
        demos = subprocess.run([sinc, "demos"], env=self.env, stdout=subprocess.PIPE,
                               stderr=subprocess.STDOUT, text=True, timeout=60)
        self.assertEqual(demos.returncode, 0, demos.stdout)
        self.assertIn("orders", demos.stdout)
        self.assertNoDocker()

    def test_install_piped_to_sh_with_settings(self):
        bin_dir = self.new_bin()
        result = self.install(self.dist, stdin_script=True, SINC_BIN_DIR=bin_dir, SINC_NO_START="1")
        self.assertInstalled(result, bin_dir)

    def test_wrong_checksum_installs_nothing(self):
        bad = os.path.join(self.tmp, "bad-dist")
        shutil.copytree(self.dist, bad)
        with open(os.path.join(bad, "sinc.sha256"), "w") as f:
            f.write("0" * 64 + "  sinc\n")
        bin_dir = self.new_bin()
        result = self.install(bad, "--bin-dir", bin_dir, "--no-start")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("Checksum mismatch. The download is damaged or was tampered with. Nothing was installed.",
                      result.stdout)
        self.assertFalse(os.path.exists(os.path.join(bin_dir, "sinc")), "sinc was installed anyway")
        self.assertNoDocker()

    def test_damaged_download_installs_nothing(self):
        bad = os.path.join(self.tmp, "damaged-dist")
        shutil.copytree(self.dist, bad)
        with open(os.path.join(bad, "sinc"), "ab") as f:
            f.write(b"\n# one more line\n")
        bin_dir = self.new_bin()
        result = self.install(bad, "--bin-dir", bin_dir, "--no-start")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("Checksum mismatch", result.stdout)
        self.assertFalse(os.path.exists(os.path.join(bin_dir, "sinc")), "sinc was installed anyway")

    def test_missing_file_fails(self):
        empty = os.path.join(self.tmp, "empty-dist")
        os.makedirs(empty)
        shutil.copy2(os.path.join(self.dist, "install.sh"), empty)
        bin_dir = self.new_bin()
        result = self.install(empty, "--bin-dir", bin_dir, "--no-start")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("Could not download file://%s/sinc" % empty, result.stdout)
        self.assertFalse(os.path.exists(os.path.join(bin_dir, "sinc")), "sinc was installed anyway")


if __name__ == "__main__":
    unittest.main()
