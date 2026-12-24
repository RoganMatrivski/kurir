"""Runs an installed kurir_ai2 wheel against a real producer.

Needs KURIR_AI2_TEST_REDIS, and the programs from
`cargo build -p kurir-ai2-echo -p kurir-ai2-cli`. KURIR_AI2_BIN says where they
are, target/debug by default.
"""

import _thread
import asyncio
import os
import signal
import subprocess
import sys
import sysconfig
import tempfile
import threading
import time
import unittest
import uuid
from pathlib import Path

import kurir_ai2

BIN = Path(os.environ.get("KURIR_AI2_BIN", Path(__file__).parents[2] / "target/debug"))
# A worker that's silent for 30 seconds loses its jobs, see `Store::connect`.
LONGER_THAN_DEAD = 35


class Steps:
    def run(self, step, file):
        folder = Path(file.folder)
        wanted = (folder / "input").read_text()
        with open(folder / "tries", "a") as tries:
            tries.write(step + "\n")
        if wanted == "bad":
            return False, kurir_ai2.StepError(message="not my kind of file", retry=False)
        if wanted == "flaky" and len((folder / "tries").read_text().split()) == 1:
            raise ValueError("bad luck")
        if wanted.startswith("busy"):
            end = time.monotonic() + float(wanted.split()[1])
            while time.monotonic() < end:
                pass
        (folder / "output").write_text(wanted.upper())
        return True, None


def ctrl_c_when(file):
    while not file.exists():
        time.sleep(0.05)
    if os.name == "nt":
        _thread.interrupt_main()  # os.kill would end the process at once
    else:
        os.kill(os.getpid(), signal.SIGINT)  # interrupt_main doesn't wake asyncio


def run_worker(stop_file):
    """The README's example, plus something that presses Ctrl-C."""
    threading.Thread(target=ctrl_c_when, args=[stop_file], daemon=True).start()
    worker = kurir_ai2.Worker(["work"], Steps())
    try:
        asyncio.run(worker.wait())
    except KeyboardInterrupt:
        pass
    finally:
        worker.stop()
        asyncio.run(worker.wait())


class WorkerTests(unittest.TestCase):
    def setUp(self):
        dir = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.addCleanup(dir.cleanup)
        self.dir = Path(dir.name)
        self.redis = os.environ["KURIR_AI2_TEST_REDIS"]
        self.prefix = f"test-{uuid.uuid4()}"
        nodes = ["producer", "worker", "other"]
        for node in nodes:
            self.configure(node, [])
        ids = {node: self.program(node, "kurir-ai2", "id") for node in nodes}
        for node in nodes:
            self.configure(node, [ids[n] for n in nodes if n != node])

    def configure(self, node, peers):
        folder = self.dir.as_posix()
        (self.dir / f"{node}.toml").write_text(f"""
name = "{node}"
redis_url = "{self.redis}"
prefix = "{self.prefix}"
listen = "127.0.0.1:0"
peers = {peers}
folder = "{folder}/files"
storage = "{folder}/results"
[slips]
echo = [{{ name = "fetch" }}, {{ name = "work" }}, {{ name = "release" }}]
""")

    def env(self, node):
        base = self.dir / node
        return os.environ | {
            "KURIR_AI2_CONFIG": f"{base}.toml",
            "KURIR_AI2_KEY": f"{base}.key",
            "KURIR_AI2_DATA": f"{base}-data",
        }

    def program(self, node, name, *args):
        program = BIN / (name + sysconfig.get_config_var("EXE"))
        run = subprocess.run([program, *args], env=self.env(node), capture_output=True, text=True, check=True)
        return run.stdout.strip()

    def start(self, node, *command):
        with open(self.dir / f"{node}.log", "wb") as log:
            process = subprocess.Popen(command, env=self.env(node), stdout=log, stderr=log)
        self.addCleanup(process.wait)
        self.addCleanup(process.kill)
        return process

    def start_worker(self, node):
        return self.start(node, sys.executable, __file__, "worker", self.dir / f"{node}.stop")

    def start_all(self, *workers):
        echo = BIN / ("kurir-ai2-echo" + sysconfig.get_config_var("EXE"))
        self.start("producer", echo, "producer")
        started = [self.start_worker(node) for node in workers]
        self.wait_for("the producer", lambda: (self.dir / "files/in").is_dir())
        return started

    def drop(self, content):
        (self.dir / "files/in" / f"{content.split()[0]}.txt").write_text(content)

    def wait_for(self, what, done, seconds=60):
        end = time.monotonic() + seconds
        while not (result := done()):
            if time.monotonic() > end:
                logs = "\n".join(f"== {log.name}\n{log.read_text()[-3000:]}" for log in self.dir.glob("*.log"))
                self.fail(f"waited {seconds} s for {what}\n{logs}")
            time.sleep(0.05)
        return result

    def find(self, pattern):
        return next(self.dir.glob(pattern), None)

    def test_files_end_up_where_they_belong(self):
        self.start_all("worker")
        for content in ["good", "flaky", "bad"]:
            self.drop(content)
        for name, tries in [("good", 1), ("flaky", 2)]:
            done = self.wait_for(f"{name}.txt", lambda: self.find(f"files/done/*/{name}.txt"))
            results = self.dir / "results" / done.parent.name
            self.assertEqual((results / "output").read_text(), name.upper())
            self.assertEqual((results / "tries").read_text().split(), ["work"] * tries)
        why = self.wait_for("the reason", lambda: self.find("files/failed/*/kurir-error.txt"))
        self.wait_for("all of it", why.read_text)
        self.assertIn("not my kind of file", why.read_text())

    def test_a_busy_step_keeps_its_job(self):
        self.start_all("worker", "other")
        self.drop(f"busy {LONGER_THAN_DEAD}")
        done = self.wait_for("busy.txt", lambda: self.find("files/done/*/busy.txt"), LONGER_THAN_DEAD + 30)
        tries = self.dir / "results" / done.parent.name / "tries"
        self.assertEqual(tries.read_text().split(), ["work"])

    def test_ctrl_c_lets_the_step_finish(self):
        [worker] = self.start_all("worker")
        self.drop("busy 2")
        self.wait_for("the step to start", lambda: self.find("results/*/tries"))
        (self.dir / "worker.stop").touch()
        self.wait_for("the worker to stop", lambda: worker.poll() is not None, 30)
        self.assertEqual(worker.returncode, 0, (self.dir / "worker.log").read_text())
        self.assertTrue(self.find("results/*/output"))

    def test_problems_reach_python(self):
        self.redis = "redis://127.0.0.1:1"
        self.configure("worker", [])
        worker = self.start_worker("worker")
        self.wait_for("the worker to give up", lambda: worker.poll() is not None)
        self.assertNotEqual(worker.returncode, 0)
        self.assertIn("can't use `redis_url`", (self.dir / "worker.log").read_text())


if __name__ == "__main__":
    if sys.argv[1:2] == ["worker"]:
        run_worker(Path(sys.argv[2]))
    else:
        unittest.main()
