#!/usr/bin/env python3
"""Tests for dots.py: steering, mail, init, tick/board and release updates.

Run with: cd tools && python3 -m unittest test_dots -q
No external network or ssh: update cases use a loopback server and all cases use a temporary base.
"""

import glob
import hashlib
import io
import json
import os
import pathlib
import queue
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock
from contextlib import redirect_stderr, redirect_stdout
from http.server import BaseHTTPRequestHandler, HTTPServer

sys.dont_write_bytecode = True  # leave no __pycache__ next to the tool
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import dots as d  # noqa: E402

SCRIPT = os.path.join(HERE, "dots.py")
ID_RE = re.compile(r"^m-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{4}$")
MAIL_KEYS = {"v", "id", "t", "from", "to", "task", "kind", "re", "text", "refs"}
LIVE_KEYS = {"t", "agent", "role", "model", "project", "task", "state", "host", "note", "evidence"}
MEMORY_KEYS = {"v", "t", "dot", "agent", "project", "task", "state", "host", "goal", "doing", "next",
               "decisions", "blockers"}
TICK = ("--task", "issue 1", "--host", "local", "--note", "note", "--evidence", "rev/x-20261123")
FIRST = ("--role", "구현", "--model", "requested gpt-6.3-astra persistent; runtime does not display effective",
         "--project", "proj", "--goal", "goal", "--doing", "doing", "--next", "next")


def run(args, base, stdin=None, timeout=20, env=None):
    merged = dict(os.environ, DOTS_OPS_BASE=base, PYTHONDONTWRITEBYTECODE="1", DOTS_AUTO_UPDATE="0")
    if env:
        merged.update(env)
    return subprocess.run([sys.executable, SCRIPT] + list(args), input=stdin, env=merged,
                          capture_output=True, text=True, timeout=timeout)


def spawn(args, base, body=None, env=None):
    """Start the tool, and hand it `body` on stdin when one is given. The pipe is written, closed and
    then forgotten: since Python 3.12 `communicate` flushes stdin, so a closed pipe left on the object
    makes it raise ValueError instead of returning the output. Every stdin-writing case goes through
    here so there is one place that knows this."""
    merged = dict(os.environ, DOTS_OPS_BASE=base, PYTHONDONTWRITEBYTECODE="1", DOTS_AUTO_UPDATE="0")
    if env:
        merged.update(env)
    p = subprocess.Popen([sys.executable, SCRIPT] + list(args), env=merged, stdin=subprocess.PIPE,
                         stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if body is not None:
        p.stdin.write(body)
        p.stdin.close()
        p.stdin = None
    return p


def wait_for(target, seconds=5.0):
    """True once the path exists, or once the callable returns true."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if target() if callable(target) else os.path.exists(target):
            return True
        time.sleep(0.02)
    return False


def marker_files(base, agent="agent-1"):
    """Every `wait` marker for that agent: one file per waiting process."""
    folder = os.path.join(base, "listen")
    return sorted(glob.glob(os.path.join(folder, f"{agent}.*.json"))) if os.path.isdir(folder) else []


def lines(path):
    try:
        with open(path, encoding="utf-8") as fh:
            return [json.loads(ln) for ln in fh if ln.strip()]
    except FileNotFoundError:
        return []


def read(path):
    with open(path, encoding="utf-8") as fh:
        return fh.read()


class Base(unittest.TestCase):
    """A temporary shared folder patched into the module, so in-process calls use it too."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.base = self._tmp.name
        self._saved = d.BASE
        d.BASE = self.base
        self.procs = []
        self.make_dot("DOT-A")
        self.make_project("proj", "proj-main")

    def tearDown(self):
        for p in self.procs:
            if p.poll() is None:
                p.kill()
                p.wait(timeout=5)
            for stream in (p.stdout, p.stderr):
                if stream:
                    stream.close()
        d.BASE = self._saved
        self._tmp.cleanup()

    def make_dot(self, dot):
        os.makedirs(os.path.join(self.base, "live", dot), exist_ok=True)
        os.makedirs(os.path.join(self.base, "memory", dot), exist_ok=True)

    def make_project(self, project, main):
        os.makedirs(os.path.join(self.base, project, "mail"), exist_ok=True)
        cfg = d.load_json(os.path.join(self.base, "dots.json")) or {
            "v": 1, "dots": [], "projects": [], "hosts": []}
        if project not in [p.get("id") for p in cfg["projects"]]:
            cfg["projects"].append({"id": project, "main": main})
        d.write_atomic(os.path.join(self.base, "dots.json"), json.dumps(cfg, indent=1) + "\n")

    def send(self, agent="agent-1", kind="task", task="issue 1", text="do it", project="proj", refs=()):
        args = ["send", project, agent, kind, task] + [x for r in refs for x in ("--ref", r)]
        res = run(args, self.base, stdin=text)
        self.assertEqual(res.returncode, 0, res.stderr)
        return res.stdout.splitlines()[0]

    def tick(self, *extra, agent="agent-1", dot="DOT-A", state="start"):
        """A tick with the first-tick fields; every value is valid unless a case overrides it."""
        args = ["tick", dot, agent, state] + list(TICK) + list(FIRST) + list(extra)
        return run(args, self.base)

    def start_wait(self, agent="agent-1", dot="DOT-A", timeout=30):
        p = spawn(["wait", dot, agent, "--timeout", str(timeout)], self.base)
        self.procs.append(p)
        self.assertTrue(wait_for(lambda: marker_files(self.base, agent), 5.0),
                        "wait never wrote its listening marker")
        return p

    def take(self, mid, agent="agent-1"):
        """Mark everything up to mid read, the way an agent's next tick does."""
        res = self.tick("--took", mid, agent=agent, state="step")
        self.assertEqual(res.returncode, 0, res.stderr)
        return res


class WaitTests(Base):
    def test_send_wakes_a_blocking_wait_under_three_seconds(self):
        p = self.start_wait()
        started = time.monotonic()
        mid = self.send(text="steer now")
        out, err = p.communicate(timeout=10)
        elapsed = time.monotonic() - started
        self.assertEqual(p.returncode, 0, err)
        self.assertLess(elapsed, 3.0, out)
        self.assertIn(mid, out)
        self.assertIn("MAIL_NEW", out)
        self.assertIn("WAIT mail=1", out)
        self.assertEqual(marker_files(self.base), [])

    def test_wait_returns_at_once_on_unread_mail(self):
        mid = self.send(text="already here")
        started = time.monotonic()
        res = run(["wait", "DOT-A", "agent-1", "--timeout", "30"], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertLess(time.monotonic() - started, 3.0)
        self.assertIn(mid, res.stdout)
        self.assertNotIn("WAIT listening", res.stdout)
        self.assertEqual(marker_files(self.base), [])

    def test_delivered_mail_is_marked_read_so_the_next_wait_blocks(self):
        mid = self.send(text="steer once")
        self.assertEqual(run(["wait", "DOT-A", "agent-1", "--timeout", "30"], self.base).returncode, 0)
        self.assertEqual(d.marker(os.path.join(self.base, "proj", "mail", "agent-1", ".agent-read")), mid)
        # the documented loop is wait -> act -> wait; the same line must not come back
        res = run(["wait", "DOT-A", "agent-1", "--timeout", "2"], self.base)
        self.assertEqual(res.returncode, 3, res.stdout)
        self.assertNotIn(mid, res.stdout)
        self.assertIn("WAIT timeout", res.stdout)

    def test_wait_times_out_with_exit_three_and_no_marker(self):
        started = time.monotonic()
        res = run(["wait", "DOT-A", "agent-1", "--timeout", "1"], self.base)
        self.assertEqual(res.returncode, 3, res.stdout + res.stderr)
        self.assertLess(time.monotonic() - started, 10)
        tail = res.stdout.strip().splitlines()[-1]
        self.assertTrue(tail.startswith("WAIT timeout"), tail)
        self.assertIn("unread=0", tail)
        self.assertEqual(marker_files(self.base), [])

    def test_sigterm_removes_the_marker_and_exits_four(self):
        p = self.start_wait()
        p.send_signal(signal.SIGTERM)
        p.communicate(timeout=10)
        self.assertEqual(p.returncode, 4)  # not 0: no mail was delivered
        self.assertEqual(marker_files(self.base), [])

    def test_marker_records_pid_dot_until_and_host(self):
        p = self.start_wait()
        marker = d.load_json(marker_files(self.base)[0])
        self.assertEqual(marker["pid"], p.pid)
        self.assertEqual(marker["dot"], "DOT-A")
        self.assertIsNotNone(d.parse_t(marker["until"]))
        self.assertTrue(marker["host"])
        p.send_signal(signal.SIGTERM)
        p.communicate(timeout=10)

    def test_two_waiters_keep_their_own_marker(self):
        first = self.start_wait()
        second = self.start_wait()
        self.assertTrue(wait_for(lambda: len(marker_files(self.base)) == 2, 5.0), marker_files(self.base))
        second.send_signal(signal.SIGTERM)
        second.communicate(timeout=10)
        # the survivor still owns a marker, so send does not fall through to the wake command
        self.assertEqual(len(marker_files(self.base)), 1)
        res = run(["send", "proj", "agent-1", "task", "issue 1"], self.base, stdin="two")
        self.assertIn("LISTENING", res.stdout)
        first.communicate(timeout=10)
        self.assertEqual(marker_files(self.base), [])

    def test_send_reports_listening_then_not_listening_after_a_stale_marker(self):
        p = self.start_wait()
        res = run(["send", "proj", "agent-1", "task", "issue 1"], self.base, stdin="one")
        self.assertIn("LISTENING", res.stdout)
        self.assertIn("pid=", res.stdout)
        p.communicate(timeout=10)
        self.take(res.stdout.splitlines()[0])
        # a marker of this host whose pid is gone counts as not listening
        d.write_atomic(os.path.join(self.base, "listen", "agent-1.999999.json"),
                       json.dumps({"pid": 999999, "dot": "DOT-A", "since": d.now(),
                                   "until": d.iso_after(600), "host": socket.gethostname()}) + "\n")
        res = run(["send", "proj", "agent-1", "task", "issue 1"], self.base, stdin="two")
        self.assertIn("NOT_LISTENING", res.stdout)
        self.assertIn("last_tick=", res.stdout)
        self.assertIn("DOORBELL", res.stdout)
        self.assertEqual(marker_files(self.base), [])  # send pruned the dead marker

    def test_a_marker_from_another_host_is_judged_by_until_not_by_its_pid(self):
        os.makedirs(os.path.join(self.base, "listen"), exist_ok=True)
        path = os.path.join(self.base, "listen", "agent-1.999999.json")
        # a foreign pid says nothing here: while `until` is ahead, that agent is listening
        d.write_atomic(path, json.dumps({"pid": 999999, "dot": "DOT-A", "since": d.now(),
                                         "until": d.iso_after(600), "host": "the-other-vm"}) + "\n")
        self.assertIsNotNone(d.listen_state("agent-1"))
        # ... even when the number happens to be a live pid on this machine
        d.write_atomic(path, json.dumps({"pid": os.getpid(), "dot": "DOT-A", "since": d.now(),
                                         "until": d.iso_after(600), "host": "the-other-vm"}) + "\n")
        self.assertIsNotNone(d.listen_state("agent-1"))
        # a foreign marker whose `until` has passed is not listening
        d.write_atomic(path, json.dumps({"pid": os.getpid(), "dot": "DOT-A", "since": "2020-01-01T00:00:00Z",
                                         "until": "2020-01-01T00:00:01Z", "host": "the-other-vm"}) + "\n")
        self.assertIsNone(d.listen_state("agent-1"))

    def test_a_past_until_counts_as_not_listening(self):
        os.makedirs(os.path.join(self.base, "listen"), exist_ok=True)
        d.write_atomic(os.path.join(self.base, "listen", "agent-1.1234.json"),
                       json.dumps({"pid": os.getpid(), "dot": "DOT-A", "since": "2020-01-01T00:00:00Z",
                                   "until": "2020-01-01T00:00:01Z", "host": socket.gethostname()}) + "\n")
        self.assertIsNone(d.listen_state("agent-1"))

    def test_a_dotted_agent_id_does_not_count_as_a_listener_for_its_prefix(self):
        os.makedirs(os.path.join(self.base, "listen"), exist_ok=True)
        d.write_atomic(os.path.join(self.base, "listen", "agent-1.x.{}.json".format(os.getpid())),
                       json.dumps({"pid": os.getpid(), "dot": "DOT-A", "since": d.now(),
                                   "until": d.iso_after(600), "host": socket.gethostname()}) + "\n")
        self.assertIsNone(d.listen_state("agent-1"))
        self.assertIsNotNone(d.listen_state("agent-1.x"))
        res = run(["send", "proj", "agent-1", "task", "issue 1"], self.base, stdin="one")
        self.assertIn("NOT_LISTENING", res.stdout)
        # agent-1's send never prunes agent-1.x's live marker
        self.assertEqual(len(marker_files(self.base)), 1)

    def test_bad_ids_are_refused(self):
        self.assertEqual(run(["wait", "DOT-A", "bad id", "--timeout", "1"], self.base).returncode, 2)
        self.assertEqual(run(["wait", "bad dot", "agent-1", "--timeout", "1"], self.base).returncode, 2)
        self.assertEqual(run(["wait", "DOT-A", "agent-1", "--timeout", "0"], self.base).returncode, 2)

    def test_a_folder_where_the_read_marker_belongs_does_not_kill_wait(self):
        # .agent-read sits in the mailbox the root writes: a folder there used to end the wait with a
        # traceback, which for an agent holding the command open is the same as ending its turn
        mid = self.send(text="handle this")
        box = os.path.join(self.base, "proj", "mail", "agent-1")
        os.makedirs(os.path.join(box, ".agent-read"))
        res = run(["wait", "DOT-A", "agent-1", "--timeout", "3"], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn(f"MAIL_NEW proj {mid}", res.stdout)
        self.assertIn("it stays unread", res.stderr)      # said once, on stderr, not raised
        self.assertNotIn("Traceback", res.stderr)

    def test_a_fifo_in_place_of_the_inbox_does_not_hang_wait(self):
        # the same FIFO an agent holding `wait` open would otherwise sit on forever: it reads as no
        # mail, so the command reaches its own timeout instead of blocking past it
        self.send(text="handle this")
        inbox = os.path.join(self.base, "proj", "mail", "agent-1", "in.jsonl")
        os.unlink(inbox)
        os.mkfifo(inbox)
        res = run(["wait", "DOT-A", "agent-1", "--timeout", "1"], self.base, timeout=8)
        self.assertEqual(res.returncode, 3, res.stdout + res.stderr)
        self.assertIn(f"dots: cannot read {inbox} (not a regular file); treated as no lines",
                      res.stderr)
        self.assertNotIn("Traceback", res.stderr)

class WakeTests(Base):
    def test_wake_argv_runs_once_with_placeholders(self):
        target = os.path.join(self.base, "wake.txt")
        argv = [sys.executable, "-c",
                "import sys, pathlib; pathlib.Path(sys.argv[1]).write_text(' '.join(sys.argv[2:]))",
                target, "{project}", "{agent}", "{id}", "{dot}"]
        cfg = d.load_json(os.path.join(self.base, "dots.json"))
        cfg["dots"] = [{"id": "DOT-A"}]
        d.write_atomic(os.path.join(self.base, "dots.json"), json.dumps(cfg, indent=1) + "\n")
        res = run(["send", "proj", "agent-1", "task", "issue 1", "--wake-cmd", json.dumps(argv)],
                  self.base, stdin="wake the agent")
        mid = res.stdout.splitlines()[0]
        self.assertIn("NOT_LISTENING", res.stdout)
        self.assertIn("WAKE ran", res.stdout)
        self.assertIn("WAKE exit=0", res.stdout)
        self.assertEqual(read(target).split(), ["proj", "agent-1", mid, "DOT-A"])

    def test_wake_is_not_run_while_the_agent_is_listening(self):
        target = os.path.join(self.base, "wake.txt")
        cfg = d.load_json(os.path.join(self.base, "dots.json"))
        cfg["dots"] = [{"id": "DOT-A"}]
        d.write_atomic(os.path.join(self.base, "dots.json"), json.dumps(cfg, indent=1) + "\n")
        wake = [sys.executable, "-c", "open(%r, 'a').write('x')" % target]
        p = self.start_wait()
        res = run(["send", "proj", "agent-1", "task", "issue 1", "--wake-cmd", json.dumps(wake)],
                  self.base, stdin="go")
        self.assertIn("LISTENING", res.stdout)
        self.assertNotIn("WAKE", res.stdout)
        p.communicate(timeout=10)
        self.assertFalse(os.path.exists(target))

    def test_wake_without_a_resolvable_dot_is_not_run(self):
        cfg = d.load_json(os.path.join(self.base, "dots.json"))
        cfg["dots"] = [{"id": "DOT-A"}, {"id": "DOT-B"}]
        d.write_atomic(os.path.join(self.base, "dots.json"), json.dumps(cfg, indent=1) + "\n")
        self.make_dot("DOT-B")
        wake = [sys.executable, "-c", "raise SystemExit(9)", "{dot}"]
        res = run(["send", "proj", "agent-1", "task", "issue 1", "--wake-cmd", json.dumps(wake)],
                  self.base, stdin="go")
        self.assertIn("WAKE not_run missing=dot", res.stdout)
        self.assertIn("DOORBELL", res.stdout)

    def test_a_closed_reader_does_not_skip_the_wake_command(self):
        target = os.path.join(self.base, "wake.txt")
        cfg = d.load_json(os.path.join(self.base, "dots.json"))
        cfg["dots"] = [{"id": "DOT-A"}]
        d.write_atomic(os.path.join(self.base, "dots.json"), json.dumps(cfg, indent=1) + "\n")
        wake = [sys.executable, "-c",
                "import sys, time, pathlib; time.sleep(0.3); pathlib.Path(sys.argv[1]).write_text('ran')",
                target]
        p = spawn(["send", "proj", "agent-1", "task", "issue 1", "--wake-cmd", json.dumps(wake)],
                  self.base, body="go")
        self.procs.append(p)
        self.assertRegex(p.stdout.readline().strip(), ID_RE)  # the id only; then the reader goes away
        p.stdout.close()
        err = p.stderr.read()
        p.wait(timeout=20)
        self.assertEqual(p.returncode, 0, err)
        self.assertNotIn("Traceback", err)
        self.assertTrue(os.path.exists(target))


class TickTests(Base):
    def test_unread_mail_is_printed_before_the_live_line(self):
        mid = self.send(text="steer mid-task")
        res = self.tick()
        self.assertEqual(res.returncode, 0, res.stderr)
        out = res.stdout
        self.assertIn(f"MAIL_FIRST 1 unread", out)
        self.assertIn(mid, out)
        self.assertLess(out.index("MAIL_NEW"), out.index("LIVE "))
        self.assertIn("handle these before your next step", out)

    def test_took_moves_the_marker_and_is_not_repeated_as_new(self):
        first = self.send(text="one")
        second = self.send(text="two")
        res = self.tick("--took", first)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn(second, res.stdout)
        self.assertNotIn(f"MAIL_NEW proj {first}", res.stdout)
        self.assertEqual(d.marker(os.path.join(self.base, "proj", "mail", "agent-1", ".agent-read")), first)

    def test_a_bad_byte_costs_one_mail_line_not_the_rest_of_the_mailbox(self):
        # the root appends bytes, so one byte that is not UTF-8 is a shape the tool must survive. Reading
        # the stream would drop every line from that byte to the next buffer boundary, so a real message
        # written after it would never be rung; one bad byte costs exactly the line it sits on
        box = os.path.join(self.base, "proj", "mail", "agent-1")
        os.makedirs(box, exist_ok=True)

        def mail_line(mid, text):
            return json.dumps({"v": 1, "id": mid, "t": d.now(), "from": "proj-main", "to": "agent-1",
                               "task": "issue 1", "kind": "task", "re": None, "text": text,
                               "refs": []}) + "\n"
        with open(os.path.join(box, "in.jsonl"), "wb") as fh:
            for i in range(3):
                fh.write(mail_line(f"m-20260101T000000Z-000{i}", "before the bad byte").encode())
            fh.write(b'{"v": 1, "text": "not UTF-8 \xff"}\n')
            fh.write(mail_line("m-20260101T000000Z-0009", "after the bad byte").encode())
        res = self.tick()
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(res.stdout.count("MAIL_NEW"), 4, res.stdout)   # three, then the one after it
        self.assertIn("after the bad byte", res.stdout)
        self.assertIn(f"skipped 1 line in {os.path.join(box, 'in.jsonl')}", res.stderr)
        self.assertNotIn("treated as no lines", res.stderr)   # the file itself is readable

    def test_a_mailbox_whose_lines_end_in_cr_is_read(self):
        # a hand-written mailbox may end its lines in a bare \r, which a text-mode read used to accept.
        # Splitting bytes on b"\n" alone made the whole file one unparseable line: zero messages, and no
        # warning, because the file was readable. Mail that exists must never read as no mail
        box = os.path.join(self.base, "proj", "mail", "agent-1")
        os.makedirs(box, exist_ok=True)

        def mail_line(mid, text):
            return json.dumps({"v": 1, "id": mid, "t": d.now(), "from": "proj-main", "to": "agent-1",
                               "task": "issue 1", "kind": "task", "re": None, "text": text,
                               "refs": []})
        lines_ = [mail_line(f"m-20260101T000000Z-000{i}", "cr line ending") for i in range(2)]
        with open(os.path.join(box, "in.jsonl"), "wb") as fh:
            fh.write("\r".join(lines_).encode() + b"\r")
        res = self.tick()
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(res.stdout.count("MAIL_NEW"), 2, res.stdout)
        self.assertEqual(res.stdout.count("cr line ending"), 2, res.stdout)
        self.assertNotIn("cannot read", res.stderr)   # the file was read, not called unreadable

    def test_refused_tick_writes_nothing(self):
        live = os.path.join(self.base, "live", "DOT-A", "agent-1.jsonl")
        res = run(["tick", "DOT-A", "agent-1", "start"] + list(TICK) +
                  ["--role", "구현", "--model", "m", "--project", "proj"], self.base)  # no --goal/--doing/--next
        self.assertEqual(res.returncode, 2)
        self.assertIn("--goal", res.stderr)
        self.assertFalse(os.path.exists(live))
        self.assertFalse(os.path.exists(os.path.join(self.base, "memory", "DOT-A", "agent-1.json")))
        res = run(["tick", "DOT-A", "agent-1", "blocked"] + list(TICK) + list(FIRST), self.base)
        self.assertEqual(res.returncode, 2)
        self.assertIn("blocker", res.stderr)
        self.assertFalse(os.path.exists(live))

    def test_concurrent_ticks_keep_every_decision(self):
        self.assertEqual(self.tick().returncode, 0)
        procs = [spawn(["tick", "DOT-A", "agent-1", "step"] + list(TICK) + ["--decision", f"d{i}"], self.base)
                 for i in range(5)]
        for p in procs:
            p.communicate(timeout=30)
            self.assertEqual(p.returncode, 0)
        mem = d.load_json(os.path.join(self.base, "memory", "DOT-A", "agent-1.json"))
        # the lock serialises the ticks; which one wins the race does not matter, losing one does
        self.assertEqual(sorted(x["text"] for x in mem["decisions"]), ["d0", "d1", "d2", "d3", "d4"])
        self.assertEqual(len(lines(os.path.join(self.base, "live", "DOT-A", "agent-1.jsonl"))), 6)

    def test_board_reports_roster_slot_state_and_skips_bad_ids(self):
        self.assertEqual(self.tick().returncode, 0)
        roster = {"slots": [{"agent": "agent-1", "slot_state": "working"}, {"agent": "bad id!", "state": "x"}]}
        d.write_atomic(os.path.join(self.base, "live", "DOT-A", "roster.json"),
                       json.dumps(roster) + "\n")
        res = run(["board", "--json"], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        data = json.loads(res.stdout)
        row = next(r for r in data["agents"] if r["agent"] == "agent-1")
        self.assertEqual(row["roster"], "working")
        self.assertTrue(any("without a valid agent id" in e["error"] for e in data["errors"]))
        text = run(["board"], self.base).stdout
        self.assertIn("roster=working", text)

    def write_live(self, agent, state, t, task="issue 1", dot="DOT-A"):
        line = {"t": t, "agent": agent, "role": "구현", "model": "requested x", "project": "proj",
                "task": task, "state": state, "host": "local", "note": "n", "evidence": "e"}
        with open(os.path.join(self.base, "live", dot, f"{agent}.jsonl"), "a", encoding="utf-8") as fh:
            fh.write(json.dumps(line) + "\n")

    def board_json(self):
        res = run(["board", "--json"], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        return json.loads(res.stdout)

    def test_a_finished_agent_without_memory_is_not_flagged_no_memo(self):
        self.write_live("agent-2", "done", d.now())
        self.write_live("agent-3", "blocked", d.now())
        rows = {r["agent"]: r for r in self.board_json()["agents"]}
        self.assertNotIn("NO-MEMO", rows["agent-2"]["flags"])
        self.assertIn("NO-MEMO", rows["agent-3"]["flags"])

    def test_a_roster_older_than_the_newest_live_line_is_reported_stale(self):
        roster = os.path.join(self.base, "live", "DOT-A", "roster.json")
        d.write_atomic(roster, json.dumps({"updated_at": "2026-01-01T00:00:00Z",
                                           "slots": [{"agent": "agent-2", "state": "awaits_verdict"}]}) + "\n")
        self.write_live("agent-2", "done", "2026-01-01T02:00:00Z")
        errs = [e["error"] for e in self.board_json()["errors"] if e["dot"] == "DOT-A"]
        self.assertTrue(any("120m older than the newest live line (agent-2" in e for e in errs), errs)
        self.assertIn("120m older", run(["board"], self.base).stdout)
        d.write_atomic(roster, json.dumps({"updated_at": "2026-01-01T01:45:00Z",
                                           "slots": [{"agent": "agent-2", "state": "closed"}]}) + "\n")
        self.assertFalse([e for e in self.board_json()["errors"] if e["dot"] == "DOT-A"])

    def test_a_finished_agent_with_an_older_memory_is_not_flagged_memo_behind(self):
        self.assertEqual(self.tick().returncode, 0)  # agent-1 memory on "issue 1"
        self.write_live("agent-1", "done", d.now(), task="issue 2")
        self.write_live("agent-2", "step", d.now())
        rows = {r["agent"]: r for r in self.board_json()["agents"]}
        self.assertEqual([f for f in rows["agent-1"]["flags"] if "MEMO" in f], [])
        self.assertIn("NO-MEMO", rows["agent-2"]["flags"])

    def test_roster_age_needs_a_dated_roster_and_a_v1_line(self):
        roster = os.path.join(self.base, "live", "DOT-A", "roster.json")
        d.write_atomic(roster, json.dumps({"slots": [{"agent": "agent-2", "state": "working"}]}) + "\n")
        with open(os.path.join(self.base, "live", "DOT-A", "agent-2.jsonl"), "w", encoding="utf-8") as fh:
            fh.write("2026-01-01 legacy line\n")
        self.assertFalse([e for e in self.board_json()["errors"] if e["dot"] == "DOT-A"])
        self.write_live("agent-2", "step", "2026-01-01T11:00:00+09:00")
        errs = [e["error"] for e in self.board_json()["errors"] if e["dot"] == "DOT-A"]
        self.assertTrue(any("cannot be dated" in e for e in errs), errs)
        d.write_atomic(roster, json.dumps({"updated_at": "2026-01-01T01:29:36Z", "slots": []}) + "\n")
        errs = [e["error"] for e in self.board_json()["errors"] if e["dot"] == "DOT-A"]
        self.assertTrue(any("31m older than the newest live line (agent-2 2026-01-01T02:00:00Z)" in e
                            for e in errs), errs)


class MailTests(Base):
    def test_reply_inbox_read_round_trip(self):
        mid = self.send(text="question?")
        self.assertEqual(self.tick().returncode, 0)
        res = run(["reply", "proj", "agent-1", "ack", "issue 1", "--re", mid], self.base, stdin="taken")
        self.assertEqual(res.returncode, 0, res.stderr)
        reply_id = res.stdout.strip()
        self.assertRegex(reply_id, ID_RE)
        self.assertIn(reply_id, run(["inbox"], self.base).stdout)
        self.assertIn(reply_id, run(["inbox", "proj", "agent-1"], self.base).stdout)
        self.assertEqual(run(["read", "proj", "agent-1", reply_id], self.base).returncode, 0)
        self.assertIn("MAIL none", run(["inbox"], self.base).stdout)
        self.assertEqual(d.marker(os.path.join(self.base, "proj", "mail", "agent-1", ".main-read")), reply_id)

    def test_a_fifo_in_place_of_the_inbox_is_refused_on_append(self):
        # appending is the other direction: opening a FIFO for writing blocks until a reader appears, so
        # the sender refuses the path instead of hanging, and writes no partial line
        self.send(text="first")
        inbox = os.path.join(self.base, "proj", "mail", "agent-1", "in.jsonl")
        os.unlink(inbox)
        os.mkfifo(inbox)
        res = run(["send", "proj", "agent-1", "note", "issue 1"], self.base, stdin="second", timeout=8)
        self.assertEqual(res.returncode, 2, res.stdout + res.stderr)
        self.assertIn(f"cannot append to {inbox}: it is not a regular file", res.stderr)
        self.assertNotIn("Traceback", res.stderr)

    def test_reply_needs_a_message_it_answers(self):
        self.assertEqual(run(["reply", "proj", "agent-1", "ack", "issue 1", "--re",
                              "m-20260101T000000Z-0000"], self.base, stdin="x").returncode, 2)
        self.assertEqual(run(["reply", "proj", "agent-1", "ack", "issue 1"], self.base, stdin="x").returncode, 2)
        self.assertEqual(run(["read", "proj", "agent-1", "m-20260101T000000Z-0000"], self.base).returncode, 2)

    def test_written_lines_are_mail_v1_and_marker_compatible(self):
        mid = self.send(text="first line\nsecond line", refs=("rev/x-20261123", "gate:G1"))
        self.assertEqual(self.tick("--took", mid).returncode, 0)
        run(["reply", "proj", "agent-1", "ack", "issue 1", "--re", mid], self.base, stdin="ok")
        inbox = lines(os.path.join(self.base, "proj", "mail", "agent-1", "in.jsonl"))
        outbox = lines(os.path.join(self.base, "proj", "mail", "agent-1", "out.jsonl"))
        for msg in inbox + outbox:
            self.assertEqual(set(msg), MAIL_KEYS)
            self.assertEqual(msg["v"], 1)
            self.assertRegex(msg["id"], ID_RE)
            self.assertIsNotNone(d.parse_t(msg["t"]))
        self.assertEqual(inbox[0]["from"], "proj-main")
        self.assertEqual(inbox[0]["to"], "agent-1")
        self.assertIsNone(inbox[0]["re"])
        self.assertEqual(inbox[0]["refs"], ["rev/x-20261123", "gate:G1"])
        self.assertEqual(inbox[0]["text"], "first line\nsecond line")
        self.assertEqual(outbox[0]["re"], mid)
        self.assertEqual(outbox[0]["from"], "agent-1")
        # the same unread rule mail.py uses: the lines after the marker, in file order
        marker = d.marker(os.path.join(self.base, "proj", "mail", "agent-1", ".agent-read"))
        self.assertEqual(marker, mid)
        remaining = d.after(inbox, marker)
        self.assertEqual(remaining, [])

    def test_kind_and_text_are_checked(self):
        self.assertEqual(run(["send", "proj", "agent-1", "result", "issue 1"], self.base, stdin="x").returncode, 2)
        self.assertEqual(run(["send", "proj", "agent-1", "task", "issue 1"], self.base, stdin="  \n").returncode, 2)
        self.assertEqual(run(["reply", "proj", "agent-1", "task", "issue 1", "--re",
                              "m-20260101T000000Z-0000"], self.base, stdin="x").returncode, 2)
        leak = run(["send", "proj", "agent-1", "task", "issue 1"], self.base,
                   stdin="token sk-" + "a" * 24)
        self.assertEqual(leak.returncode, 2)
    def test_send_answers_an_agent_result_id(self):
        mid = self.send(text="do the fix")
        self.assertEqual(self.tick("--took", mid).returncode, 0)
        res = run(["reply", "proj", "agent-1", "result", "issue 1", "--re", mid, "--no-wait"], self.base,
                  stdin="done, rev/x-20261123")
        result_id = res.stdout.splitlines()[0]
        self.assertRegex(result_id, ID_RE)
        # the review and answer legs of direct mail answer the agent's own result, in out.jsonl
        review = run(["send", "proj", "agent-1", "review", "issue 1", "--re", result_id,
                      "--ref", "gate:G1 FAIL"], self.base, stdin="G1 FAIL: see the log")
        self.assertEqual(review.returncode, 0, review.stderr)
        answer = run(["send", "proj", "agent-1", "answer", "issue 1", "--re", result_id], self.base,
                     stdin="all gates PASS")
        self.assertEqual(answer.returncode, 0, answer.stderr)
        inbox = lines(os.path.join(self.base, "proj", "mail", "agent-1", "in.jsonl"))
        self.assertEqual([m["re"] for m in inbox[1:]], [result_id, result_id])
        # an id in neither file is still refused, and nothing is written
        bad = run(["send", "proj", "agent-1", "review", "issue 1", "--re", "m-20260101T000000Z-0000"],
                  self.base, stdin="x")
        self.assertEqual(bad.returncode, 2)
        self.assertEqual(len(lines(os.path.join(self.base, "proj", "mail", "agent-1", "in.jsonl"))), len(inbox))

    def test_ids_stay_unique_inside_one_mailbox(self):
        path = os.path.join(self.base, "proj", "mail", "agent-1", "in.jsonl")
        os.makedirs(os.path.dirname(path), exist_ok=True)
        fixed = "m-20261123T034500Z-1a2b"
        real = d.new_id
        d.new_id = lambda: fixed
        try:
            d.append_unique(path, d.mail_line("proj", "agent-1", "task", "t", None, [], "one", "proj-main"))
        finally:
            d.new_id = real
        again = d.mail_line("proj", "agent-1", "task", "t", None, [], "two", "proj-main")
        again["id"] = fixed
        d.append_unique(path, again)
        ids = [m["id"] for m in lines(path)]
        self.assertEqual(ids[0], fixed)
        self.assertNotEqual(ids[1], fixed)  # the second line drew another id instead of colliding
        # a duplicate already on disk cannot hold the read marker: after() resolves to the last one
        self.assertEqual(d.after([{"id": "a"}, {"id": "a"}, {"id": "b"}], "a"), [{"id": "b"}])

    def test_a_line_without_an_id_does_not_hide_older_mail(self):
        # a fresh mailbox has no read marker; a hand-written line with no id used to stand in for it,
        # so wait and tick showed only what came after that line
        mid = self.send(kind="note", text="the real note")
        box = os.path.join(self.base, "proj", "mail", "agent-1")
        with open(os.path.join(box, "in.jsonl"), "a", encoding="utf-8") as fh:
            fh.write(json.dumps({"t": d.now(), "from": "proj-main", "to": "agent-1",
                                 "text": "hand-written, no id"}) + "\n")
        self.assertEqual(d.unread_upto(box, None)[0]["id"], mid)
        res = run(["wait", "DOT-A", "agent-1", "--timeout", "2"], self.base)
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertIn(f"MAIL_NEW proj {mid}", res.stdout)
        # the same holds for replies: an out.jsonl line with "id": null hides nothing from inbox
        with open(os.path.join(box, "out.jsonl"), "w", encoding="utf-8") as fh:
            fh.write(json.dumps({"id": None, "kind": "note", "text": "x"}) + "\n")
            fh.write(json.dumps({"id": "m-20260101T000000Z-cccc", "kind": "note", "task": "t",
                                 "text": "a reply"}) + "\n")
        self.assertEqual([m.get("id") for m in d.mail_state(box)["unread_out"]],
                         [None, "m-20260101T000000Z-cccc"])

    def test_a_base_with_glob_characters_still_finds_mail(self):
        # the base is a user path; `[` in it used to make every mailbox lookup match nothing
        outer = tempfile.TemporaryDirectory()
        self.addCleanup(outer.cleanup)
        base = os.path.join(outer.name, "br[ack]", "base")
        os.makedirs(os.path.join(base, "live", "DOT-A"))
        os.makedirs(os.path.join(base, "proj", "mail"))
        res = run(["send", "proj", "agent-1", "task", "issue 1"], base, stdin="do it")
        self.assertEqual(res.returncode, 0, res.stderr)
        mid = res.stdout.splitlines()[0]
        res = run(["wait", "DOT-A", "agent-1", "--timeout", "2"], base)
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertIn(f"MAIL_NEW proj {mid}", res.stdout)
        res = run(["watch", "--after-min", "0", "--wake-cmd", json.dumps(["true"])], base)
        self.assertIn(f"WATCH_WAKE proj agent-1 {mid}", res.stdout)

    def test_a_folder_where_a_read_marker_belongs_does_not_crash_tick_or_read(self):
        mid = self.send(text="handle this")
        box = os.path.join(self.base, "proj", "mail", "agent-1")
        os.makedirs(os.path.join(box, ".agent-read"))
        res = self.tick("--took", mid, state="step")
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("it stays unread", res.stderr)
        self.assertNotIn("Traceback", res.stderr)
        self.assertEqual(glob.glob(os.path.join(box, ".agent-read.tmp.*")), [])   # no temp left behind
        rid = run(["reply", "proj", "agent-1", "note", "issue 1", "--re", mid], self.base,
                  stdin="seen").stdout.splitlines()[0]
        os.makedirs(os.path.join(box, ".main-read"))
        res = run(["read", "proj", "agent-1", rid], self.base)
        self.assertEqual(res.returncode, 2, res.stderr)
        self.assertIn("it stays unread", res.stderr)
        self.assertNotIn("Traceback", res.stderr)
        # a file where the project folder belongs is a message, not a traceback
        with open(os.path.join(self.base, "other"), "w", encoding="utf-8") as fh:
            fh.write("x")
        res = run(["send", "other", "agent-1", "task", "issue 1"], self.base, stdin="do it")
        self.assertEqual(res.returncode, 2, res.stderr)
        self.assertIn("dots: cannot create", res.stderr)


def board_rows(base):
    res = run(["board", "--json"], base)
    assert res.returncode == 0, res.stderr
    return {r["agent"]: r for r in json.loads(res.stdout)["agents"]}


class RulesTests(Base):
    """The dot root may never paste the brief, so the tool repeats the rules by itself."""

    def test_the_first_agent_command_prints_the_rules_before_its_output(self):
        res = self.tick()
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("AGENT_RULES", res.stdout)
        self.assertLess(res.stdout.index("AGENT_RULES"), res.stdout.index("LIVE "))
        again = self.tick(state="step")
        self.assertEqual(again.returncode, 0, again.stderr)
        self.assertNotIn("AGENT_RULES", again.stdout)   # once, not on every command

    def test_a_first_wait_prints_the_rules_too(self):
        mid = self.send()
        res = run(["wait", "DOT-A", "agent-1", "--timeout", "5"], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("AGENT_RULES", res.stdout)
        self.assertLess(res.stdout.index("AGENT_RULES"), res.stdout.index(mid))

    def test_the_main_session_commands_never_print_the_rules(self):
        self.send()
        for args in (["board"], ["inbox"], ["memo", "DOT-A", "agent-1"]):
            self.assertNotIn("AGENT_RULES", run(args, self.base).stdout, args)
    def test_a_stub_memory_does_not_swallow_the_rules(self):
        # the memory folder is writable by the dot root, so a file that merely exists must not count:
        # only the memory `tick` would have written silences the banner
        path = os.path.join(self.base, "memory", "DOT-A", "agent-1.json")
        d.write_atomic(path, "{}\n")
        res = self.tick()
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("AGENT_RULES", res.stdout)
        self.assertEqual(d.load_json(path)["agent"], "agent-1")   # tick wrote the real one over it
        self.assertNotIn("AGENT_RULES", self.tick(state="step").stdout)


class ReplyWaitTests(Base):
    """reply result|question|block stays open, so the answer is that command's output."""

    def start_reply(self, *args, agent="agent-1", body="done, rev/x-20261123"):
        p = spawn(["reply", "proj", agent, *args], self.base, body=body)
        self.procs.append(p)
        return p

    def test_a_result_waits_and_prints_the_answer(self):
        mid = self.send(text="fix it")
        self.assertEqual(self.tick("--took", mid).returncode, 0)
        p = self.start_reply("result", "issue 1", "--re", mid, "--timeout", "30")
        self.assertTrue(wait_for(lambda: marker_files(self.base), 5.0), "reply never opened a wait marker")
        out_path = os.path.join(self.base, "proj", "mail", "agent-1", "out.jsonl")
        result = lines(out_path)[0]   # written before the wait, so the id is here
        rid = result["id"]
        answer = run(["send", "proj", "agent-1", "answer", "issue 1", "--re", rid], self.base,
                     stdin="all gates PASS")
        self.assertEqual(answer.returncode, 0, answer.stderr)
        aid = answer.stdout.splitlines()[0]
        out, err = p.communicate(timeout=30)
        self.assertEqual(p.returncode, 0, err)
        self.assertEqual(out.splitlines()[0], rid)   # the id is still the first line
        self.assertIn("REPLY waiting for the answer", out)
        self.assertIn("do not end the turn", out)
        self.assertIn(aid, out)   # the answer is this command's output
        self.assertIn("all gates PASS", out)
        self.assertEqual(marker_files(self.base), [])
        self.assertEqual((result["kind"], result["re"]), ("result", mid))

    def test_a_result_that_gets_no_answer_exits_three_and_leaves_no_marker(self):
        p = self.start_reply("result", "issue 1", "--ref", "rev/x", "--dot", "DOT-A", "--timeout", "1")
        out, err = p.communicate(timeout=20)
        self.assertEqual(p.returncode, 3, out + err)   # not 0: no answer arrived
        self.assertIn("WAIT timeout", out)
        self.assertEqual(marker_files(self.base), [])

    def test_no_wait_returns_at_once(self):
        started = time.monotonic()
        res = run(["reply", "proj", "agent-1", "result", "issue 1", "--ref", "rev/x", "--no-wait"],
                  self.base, stdin="done")
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertLess(time.monotonic() - started, 5.0)
        self.assertNotIn("WAIT listening", res.stdout)
        self.assertEqual(marker_files(self.base), [])
        self.assertEqual(len(lines(os.path.join(self.base, "proj", "mail", "agent-1", "out.jsonl"))), 1)

    def test_ack_answer_and_note_never_block(self):
        mid = self.send()
        for kind in ("ack", "answer", "note"):
            started = time.monotonic()
            res = run(["reply", "proj", "agent-1", kind, "issue 1", "--re", mid], self.base, stdin="ok")
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertLess(time.monotonic() - started, 5.0, kind)
            self.assertNotIn("WAIT listening", res.stdout, kind)
        self.assertEqual(marker_files(self.base), [])

    def test_only_the_answer_to_this_reply_ends_the_wait(self):
        # a note or a question that arrives while the reply waits is printed, but it is not the answer
        mid = self.send(text="fix it")
        self.assertEqual(self.tick("--took", mid).returncode, 0)
        self.send(kind="note", task="issue 1", text="a note left unread")
        p = self.start_reply("result", "issue 1", "--re", mid, "--timeout", "30")
        self.assertTrue(wait_for(lambda: marker_files(self.base), 5.0), "reply never opened a wait marker")
        rid = lines(os.path.join(self.base, "proj", "mail", "agent-1", "out.jsonl"))[0]["id"]
        time.sleep(2.0)
        self.assertIsNone(p.poll(), "mail that is not the answer ended the wait")
        answer = run(["send", "proj", "agent-1", "answer", "issue 1", "--re", rid], self.base,
                     stdin="all gates PASS")
        aid = answer.stdout.splitlines()[0]
        out, err = p.communicate(timeout=30)
        self.assertEqual(p.returncode, 0, out + err)
        self.assertIn(aid, out)
        self.assertIn("all gates PASS", out)

    def test_a_line_that_cannot_be_marked_delivered_prints_once(self):
        # a hand-written line with a bad id cannot move .agent-read, so a reply that keeps waiting
        # printed it again on every poll, once a second, for as long as the command stayed open
        path = os.path.join(self.base, "proj", "mail", "agent-1", "in.jsonl")
        os.makedirs(os.path.dirname(path), exist_ok=True)
        d.write_atomic(path, json.dumps({"v": 1, "id": "bad id!", "t": d.now(), "from": "proj-main",
                                         "to": "agent-1", "task": "issue 1", "kind": "task", "re": None,
                                         "text": "hand written", "refs": []}, ensure_ascii=False) + "\n")
        p = spawn(["reply", "proj", "agent-1", "result", "issue 1", "--ref", "rev/x", "--dot", "DOT-A",
                   "--timeout", "4"], self.base, body="done")
        self.procs.append(p)
        out, err = p.communicate(timeout=30)
        self.assertEqual(p.returncode, 3, out + err)     # the bad line is not the answer, so it waits
        self.assertEqual(out.count("MAIL_NEW"), 1, out)  # once, not once per poll
        self.assertEqual(out.count("bad id!"), 1, out)

    def test_a_first_result_without_re_is_schema_valid(self):
        # a result for work the dot root gave answers no mail line: re is null and a ref says what it is
        res = run(["reply", "proj", "agent-2", "result", "issue 1", "--ref", "rev/x-20261123", "--no-wait"],
                  self.base, stdin="done")
        self.assertEqual(res.returncode, 0, res.stderr)
        msg = lines(os.path.join(self.base, "proj", "mail", "agent-2", "out.jsonl"))[0]
        self.assertEqual(set(msg), MAIL_KEYS)
        self.assertIsNone(msg["re"])
        self.assertEqual(msg["refs"], ["rev/x-20261123"])
        self.assertEqual(msg["kind"], "result")

    def test_a_refused_reply_writes_nothing(self):
        out = os.path.join(self.base, "proj", "mail", "agent-1", "out.jsonl")
        self.assertEqual(run(["reply", "proj", "agent-1", "result", "issue 1"], self.base,
                             stdin="x").returncode, 2)        # no --re and no --ref
        self.assertEqual(run(["reply", "proj", "agent-1", "ack", "issue 1"], self.base,
                             stdin="x").returncode, 2)        # ack needs --re
        self.assertEqual(run(["reply", "proj", "agent-1", "result", "issue 1", "--re",
                              "m-20260101T000000Z-0000"], self.base, stdin="x").returncode, 2)
        self.assertFalse(os.path.exists(out))

    def test_done_is_refused_while_an_answer_is_owed(self):
        mid = self.send(kind="review", text="G1 FAIL: see the log")
        self.assertEqual(self.tick("--took", mid).returncode, 0)   # read, still unanswered
        live = os.path.join(self.base, "live", "DOT-A", "agent-1.jsonl")
        before = read(live)
        res = run(["tick", "DOT-A", "agent-1", "done"] + list(TICK) + list(FIRST), self.base)
        self.assertEqual(res.returncode, 2)
        self.assertIn("done refused", res.stderr)
        self.assertIn(mid, res.stderr)
        self.assertIn("reply proj agent-1 result", res.stderr)
        self.assertEqual(read(live), before)   # nothing was written
        # answering the review is the way out, and then done is allowed
        self.assertEqual(run(["reply", "proj", "agent-1", "ack", "issue 1", "--re", mid], self.base,
                             stdin="fixed").returncode, 0)
        done = run(["tick", "DOT-A", "agent-1", "done"] + list(TICK) + list(FIRST), self.base)
        self.assertEqual(done.returncode, 0, done.stderr)


class BoardEvidenceTests(Base):
    """Every flag comes from a line an agent or the main session wrote, never from the roster."""

    def test_mail_read_but_unanswered_on_a_silent_agent_is_flagged(self):
        mid = self.send(kind="review", text="G1 FAIL: see the log")
        self.assertEqual(self.tick("--took", mid).returncode, 0)   # an abandoned wait leaves this state
        row = board_rows(self.base)["agent-1"]
        self.assertIn("MAIL_WAITING", row["flags"])
        self.assertEqual(row["mail"]["waiting"], 1)
        self.assertEqual(row["mail"]["unanswered"], 1)
        text = run(["board"], self.base).stdout
        self.assertIn("MAIL_WAITING", text)
        self.assertIn("1 waiting", text)

    def test_an_answered_message_is_not_flagged(self):
        self.assertEqual(self.tick().returncode, 0)   # the agent's own live line puts it on the board
        mid = self.send(kind="review", text="G1 FAIL")
        self.assertEqual(run(["reply", "proj", "agent-1", "ack", "issue 1", "--re", mid], self.base,
                             stdin="fixed").returncode, 0)
        row = board_rows(self.base)["agent-1"]
        self.assertNotIn("MAIL_WAITING", row["flags"])
        self.assertEqual(row["mail"]["waiting"], 0)

    def test_a_listening_agent_is_not_flagged(self):
        mid = self.send(kind="review", text="G1 FAIL")
        self.assertEqual(self.tick("--took", mid).returncode, 0)
        p = self.start_wait()
        try:
            self.assertNotIn("MAIL_WAITING", board_rows(self.base)["agent-1"]["flags"])
        finally:
            p.send_signal(signal.SIGTERM)
            p.communicate(timeout=10)

    def test_a_done_line_with_newer_mail_is_a_stale_claim(self):
        self.assertEqual(self.tick(state="done").returncode, 0)   # nothing owed yet
        self.send(kind="task", text="keep going")
        row = board_rows(self.base)["agent-1"]
        self.assertIn("CLAIM-STALE", row["flags"])
        self.assertIn("done", row["claim_stale"])
        self.assertIn("claim:", run(["board"], self.base).stdout)

    def test_a_roster_claim_of_done_is_shown_as_the_roots_claim(self):
        self.assertEqual(self.tick().returncode, 0)   # the agent's own line says start
        d.write_atomic(os.path.join(self.base, "live", "DOT-A", "roster.json"),
                       json.dumps({"slots": [{"agent": "agent-1", "state": "done"}]}) + "\n")
        row = board_rows(self.base)["agent-1"]
        self.assertEqual(row["roster"], "done")   # the root's word, reported as such
        self.assertIn("CLAIM-STALE", row["flags"])
        self.assertIn("roster claims done", row["claim_stale"])
        self.assertIn("(the root's claim)", run(["board"], self.base).stdout)

    def test_blockers_of_the_wrong_shape_do_not_crash_board_or_tick(self):
        self.assertEqual(self.tick().returncode, 0)
        path = os.path.join(self.base, "memory", "DOT-A", "agent-1.json")
        mem = d.load_json(path)
        mem["blockers"] = 5
        d.write_atomic(path, json.dumps(mem) + "\n")
        res = run(["board"], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(board_rows(self.base)["agent-1"]["blockers"], [])
        # a string is not a list of blockers; read as characters it used to fail the 10-blocker rule
        mem["blockers"] = "0123456789ABCDEF"
        d.write_atomic(path, json.dumps(mem) + "\n")
        res = self.tick(state="step")
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(d.load_json(path)["blockers"], [])

    def test_board_without_a_live_folder_prints_an_empty_board(self):
        empty = tempfile.TemporaryDirectory()
        self.addCleanup(empty.cleanup)
        res = run(["board"], empty.name)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertNotIn("Traceback", res.stderr)

    def test_a_configured_dot_without_a_live_folder_is_reported(self):
        cfg = d.load_json(os.path.join(self.base, "dots.json"))
        cfg["dots"] = [{"id": "DOT-A"}, {"id": "DOT-B"}]
        d.write_atomic(os.path.join(self.base, "dots.json"), json.dumps(cfg, indent=1) + "\n")
        res = run(["board", "--json"], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn({"dot": "DOT-B", "error": "no live folder"}, json.loads(res.stdout)["errors"])

    def test_a_line_off_the_live_schema_is_not_a_v1_line(self):
        # the key set and state alone used to pass: empty fields and a space-separated t did too
        self.assertEqual(self.tick().returncode, 0)
        path = os.path.join(self.base, "live", "DOT-A", "agent-1.jsonl")
        good = lines(path)[-1]
        bad = [dict(good, role=""), dict(good, note="two\nlines"), dict(good, t="2026-11-24 19:00:00+00:00"),
               dict(good, agent="no spaces allowed"), dict(good, host=7)]
        for x in bad:
            self.assertFalse(d.is_v1(x), x)
        self.assertTrue(d.is_v1(good))
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(dict(good, t=d.now(), role="", state="done")) + "\n")
        self.assertEqual(board_rows(self.base)["agent-1"]["state"], "start")   # the off-format line is not newest

    def test_carried_decisions_and_blockers_of_the_wrong_shape_are_dropped(self):
        self.assertEqual(self.tick("--decision", "kept one").returncode, 0)
        path = os.path.join(self.base, "memory", "DOT-A", "agent-1.json")
        mem = d.load_json(path)
        good = mem["decisions"][0]
        mem["decisions"] = [dict(good, extra=1), {"t": "garbage", "text": "x"}, dict(good, text="x" * 900), good]
        mem["blockers"] = ["y" * 900, "a real blocker"]
        d.write_atomic(path, json.dumps(mem) + "\n")
        res = self.tick(state="step")
        self.assertEqual(res.returncode, 0, res.stderr)
        after = d.load_json(path)
        self.assertEqual(after["decisions"], [good])
        self.assertEqual(after["blockers"], ["a real blocker"])


class Release103Tests(Base):
    def test_tick_filters_decisions_before_appending_next_step(self):
        self.assertEqual(self.tick().returncode, 0)
        memory = os.path.join(self.base, "memory", "DOT-A", "agent-1.json")
        live = os.path.join(self.base, "live", "DOT-A", "agent-1.jsonl")
        valid = [{"t": "2026-06-10t11:22:33.4z", "text": "first"},
                 {"t": "2026-06-10T11:22:33+09:00", "text": "second"}]
        wrong = [{"t": "2026-06-10 11:22:33+00:00", "text": "space"},
                 {"t": "2026-02-30T11:22:33Z", "text": "date"}]
        for prior, expected in ((23, []), ({"t": "bad"}, []), (None, []), (wrong + valid, valid)):
            with self.subTest(prior=prior):
                before = lines(live)
                mem = d.load_json(memory)
                mem["decisions"] = prior
                d.write_atomic(memory, json.dumps(mem))
                res = self.tick("--decision", "new", state="step")
                self.assertEqual(res.returncode, 0, res.stderr)
                after = d.load_json(memory)
                self.assertEqual(lines(live)[:-1], before)
                self.assertEqual(after["t"], lines(live)[-1]["t"])
                self.assertEqual(after["decisions"], expected + [{"t": after["t"], "text": "new"}])

    def test_unwritable_ledger_retains_loop_clock_and_notification(self):
        self.send()
        ledger = d.state_path()
        write = d.write_atomic
        def write_fixture(path, data):
            if path == ledger:
                raise OSError("test ledger unavailable")
            return write(path, data)
        initial = d.datetime.datetime.now(d.datetime.timezone.utc)
        minutes = [0]
        class Clock(d.datetime.datetime):
            @classmethod
            def now(cls, tz=None):
                return initial + d.datetime.timedelta(minutes=minutes[0])
        def advance(_seconds):
            minutes[0] += 10
            if minutes[0] == 40:
                raise StopIteration
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(d, "write_atomic", side_effect=write_fixture), \
                mock.patch.object(d.datetime, "datetime", Clock), \
                mock.patch.object(d.signal, "signal"), mock.patch.object(d.time, "sleep", side_effect=advance), \
                mock.patch.object(d, "listen_state", return_value={"pid": 1}), \
                mock.patch.object(d, "ring", return_value=(0, None)) as ring, \
                redirect_stdout(out), redirect_stderr(err), self.assertRaises(StopIteration):
            d.main(["watch", "--loop", "10", "--after-min", "0", "--notify-after-min", "20",
                    "--notify-cmd", '["notify-test"]'])
        self.assertEqual(ring.call_count, 1)
        scans = out.getvalue().split("WATCH_CONFIG")[1:]
        self.assertEqual(["WATCH_NOTIFY" in scan for scan in scans], [False, False, True, False])
        self.assertIn("reason=notify_already", scans[-1])
        self.assertEqual(err.getvalue().count("cannot write the ledger"), 1)

    def test_one_shot_without_persistence_notifies_even_with_positive_delay(self):
        self.send()
        with mock.patch.object(d, "write_atomic", side_effect=OSError()), \
                mock.patch.object(d.signal, "signal"), mock.patch.object(d, "listen_state", return_value={"pid": 1}), \
                mock.patch.object(d, "ring", return_value=(0, None)) as ring, \
                redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            d.main(["watch", "--after-min", "0", "--notify-after-min", "20", "--notify-cmd", '["notify-test"]'])
        self.assertEqual(ring.call_count, 1)
        self.assertIn("ledger not saved; notify is due", out.getvalue())
        self.assertIn("WATCH_NOTIFY", out.getvalue())

    def test_missing_and_damaged_clocks_have_distinct_outcomes(self):
        mid = self.send()
        self.take(mid)
        ledger = d.state_path()
        os.makedirs(os.path.dirname(ledger), exist_ok=True)
        cases = ((None, "invalid"), ("", "invalid"), ("not a time", "invalid"),
                 (d.iso_after(3600), "future"), (d.iso_after(-3600), None))
        for key in ("wake_t", "held_t"):
            for value, reason in cases:
                with self.subTest(key=key, value=value):
                    d.write_atomic(ledger, json.dumps({"messages": {mid: {key: value}}}))
                    held = {"pid": 1} if key == "held_t" else None
                    with mock.patch.object(d.signal, "signal"), \
                            mock.patch.object(d, "listen_state", return_value=held), \
                            mock.patch.object(d, "ring", return_value=(0, None)) as ring, \
                            redirect_stdout(io.StringIO()) as out, self.assertRaises(SystemExit):
                        d.main(["watch", "--after-min", "0", "--notify-after-min", "20",
                                "--notify-cmd", '["notify-test"]'])
                    self.assertEqual(ring.call_count, 1)
                    output = out.getvalue()
                    self.assertIn("WATCH_NOTIFY", output)
                    if reason:
                        self.assertIn(f"unusable {key}={reason}; notify is due", output)
                        if value:
                            self.assertNotIn(value, output)
                    else:
                        self.assertNotIn("unusable " + key, output)
                    wake_time = (reason or value) if key == "wake_t" else "-"
                    self.assertIn(f"read=yes unanswered=yes wake_t={wake_time}\n", output)
                    if key == "wake_t":
                        self.assertIn(f"reason=wake_already wake_t={wake_time} ", output)
                    if key == "held_t" or reason:
                        self.assertIn("after_wake=-m", output)

    def test_init_reports_the_actual_key_and_change(self):
        for flag, other in (("wake", "notify"), ("notify", "wake")):
            for command, expected in (("one", "set"), ("one", "kept"), ("two", "replaced")):
                res = run(["init", "--base", self.base, "--dot", "DOT-A", "--yes", "--" + flag + "-cmd",
                           json.dumps([command])], self.base)
                self.assertEqual(res.returncode, 0, res.stderr)
                self.assertIn(f"INIT {flag} ({expected})", res.stdout)
                if expected == "replaced":
                    self.assertNotIn(f"INIT {other} (replaced)", res.stdout)


class WatchTests(Base):
    """The watchdog runs outside the dot and reads only mail, live lines and listen markers."""

    def config_with(self, **kw):
        path = os.path.join(self.base, "dots.json")
        cfg = d.load_json(path)
        cfg.update(kw)
        d.write_atomic(path, json.dumps(cfg, indent=1) + "\n")

    def recorder(self, name, placeholders=("{id}",)):
        """An argv that appends one line of its substituted arguments to a file in the base."""
        target = os.path.join(self.base, name)
        code = ("import pathlib, sys;"
                "pathlib.Path(sys.argv[1]).open('a').write(' '.join(sys.argv[2:]) + chr(10))")
        return target, [sys.executable, "-c", code, target, *placeholders]

    def waiting_message(self, read=True, agent="agent-1", kind="review"):
        mid = self.send(kind=kind, text="G1 FAIL: see the log", agent=agent)
        if read:
            self.assertEqual(self.tick("--took", mid, agent=agent).returncode, 0)
        return mid

    def put_roster(self, dot="DOT-A", **fields):
        self.make_dot(dot)
        path = os.path.join(self.base, "live", dot, "roster.json")
        d.write_atomic(path, json.dumps(dict({"coordinator": "lead"}, **fields)))

    def keep_full(self, *args):
        res = run(["watch", "--keep-full", "DOT-A", *args], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        return res.stdout

    def test_keep_full_wakes_coordinator_and_reports_filled_once(self):
        self.put_roster(slots_total=7, slots_unassigned=5)
        target, cmd = self.recorder("rings", ("{dot}", "{agent}", "{why}"))
        args = ["--fill-after-min", "0", "--idle-cmd", json.dumps(cmd)]
        self.assertIn("WATCH_UNDERFILLED DOT-A free=5 total=7 age=0m coordinator=lead",
                      self.keep_full(*args))
        self.put_roster(slots_total=7, slots_unassigned=0)
        self.assertIn("WATCH_FILLED DOT-A", self.keep_full(*args))
        self.assertNotIn("WATCH_FILLED DOT-A", self.keep_full(*args))
        self.assertEqual(read(target).splitlines(), ["DOT-A lead UNDERFILLED"])
        self.put_roster(slots_total=7, slots_unassigned=2)
        self.assertIn("WATCH_UNDERFILLED DOT-A free=2", self.keep_full(*args))

    def test_keep_full_restarts_keep_first_observation_and_rewake_interval(self):
        self.put_roster(slots_total=7, slots_unassigned=5)
        target, cmd = self.recorder("rings", ("{agent}",))
        args = ["--idle-cmd", json.dumps(cmd), "--rewake-min", "120"]
        self.assertIn("WATCH_SKIP DOT-A", self.keep_full(*args))
        self.assertFalse(os.path.exists(target))
        path = os.path.join(self.base, "watch", "state.json")
        state = d.load_json(path)
        state["capacity"]["DOT-A"]["since"] = d.iso_after(-31 * 60)
        d.write_atomic(path, json.dumps(state))
        self.put_roster(slots_total=7, slots_unassigned=4)
        self.assertIn("free=4 total=7 age=31m", self.keep_full(*args))
        self.assertIn("WATCH_SKIP DOT-A", self.keep_full(*args))
        self.assertEqual(read(target).split(), ["lead"])
        state = d.load_json(path)
        state["capacity"]["DOT-A"]["ring_t"] = d.iso_after(-121 * 60)
        d.write_atomic(path, json.dumps(state))
        self.assertIn("WATCH_UNDERFILLED DOT-A", self.keep_full(*args))
        self.assertEqual(read(target).split(), ["lead", "lead"])

    def test_keep_full_is_only_enabled_by_repeatable_explicit_cli_dot(self):
        for dot in ("DOT-A", "DOT-B", "DOT-C"):
            self.put_roster(dot, slots_total=7, slots_unassigned=3)
        self.config_with(dots=["DOT-C"], watch={"keep_full": ["DOT-C"]}, keep_full=["DOT-C"])
        args = ["--fill-after-min", "0"]
        self.assertNotIn("WATCH_UNDERFILLED", run(["watch", *args], self.base).stdout)
        out = self.keep_full("--keep-full", "DOT-A", "--keep-full", "DOT-B", *args)
        self.assertEqual(out.count("WATCH_UNDERFILLED DOT-A"), 1)
        self.assertIn("WATCH_UNDERFILLED DOT-B", out)
        self.assertNotIn("WATCH_UNDERFILLED DOT-C", out)

    def test_slot_counts_use_only_occupancy_not_activity_in_board_and_watch(self):
        self.put_roster(actors=[{"agent": "a", "occupies_slot": True, "state": "idle"},
                                {"agent": "b", "occupies_slot": False, "state": "working"}])
        self.put_roster("DOT-B", slots_total=7, actors=[{"agent": "lead", "occupies_slot": True}])
        for fmt in ([], ["--json"]):
            res = run(["board", "DOT-A", "DOT-B", *fmt], self.base)
            self.assertEqual(res.returncode, 0, res.stderr)
            if fmt:
                slots = json.loads(res.stdout)["slots"]
                self.assertEqual((slots["DOT-A"]["free"], slots["DOT-A"]["total"]), (1, 2))
                self.assertEqual((slots["DOT-B"]["free"], slots["DOT-B"]["total"]), (6, 7))
            else:
                self.assertIn("DOT-A slots free=1 total=2", res.stdout)
                self.assertIn("DOT-B slots free=6 total=7", res.stdout)
        self.assertIn("WATCH_UNDERFILLED DOT-A free=1 total=2", self.keep_full("--fill-after-min", "0"))

    def test_keep_full_bad_roster_never_wakes_or_declares_recovery(self):
        target, cmd = self.recorder("rings", ("{agent}",))
        args = ["--idle-cmd", json.dumps(cmd), "--fill-after-min", "0"]
        self.put_roster(slots_total=7, slots_unassigned=1)
        self.keep_full(*args)
        for bad in ({"slots_total": 1, "slots_unassigned": 2},
                    {"actors": [{"agent": "lead"}]},
                    {"slots_total": True, "slots_unassigned": 0},
                    {"slots_total": 7, "slots_unassigned": 3, "coordinator": "-bad"}):
            self.put_roster(**bad)
            out = self.keep_full(*args)
            self.assertIn("WATCH_ERROR", out)
            self.assertNotIn("WATCH_FILLED", out)
        self.assertEqual(read(target).split(), ["lead"])

    def test_keep_full_uses_ten_minute_defaults_without_changing_other_idle_wakes(self):
        self.put_roster(slots_total=7, slots_unassigned=5)
        target, cmd = self.recorder("rings", ("{agent}",))
        args = ["--idle-cmd", json.dumps(cmd)]
        first = self.keep_full(*args)
        self.assertIn("fill_after_min=default:10", first)
        self.assertIn("keep_full_rewake_min=default:10", first)
        self.assertIn(" rewake_min=default:120 ", first)
        self.assertFalse(os.path.exists(target))
        path = os.path.join(self.base, "watch", "state.json")

        def set_age(key, minutes):
            state = d.load_json(path)
            state["capacity"]["DOT-A"][key] = d.iso_after(-minutes * 60)
            d.write_atomic(path, json.dumps(state))

        set_age("since", 9)
        self.assertIn("reason=fill_grace", self.keep_full(*args))
        set_age("since", 11)
        self.assertIn("WATCH_UNDERFILLED DOT-A", self.keep_full(*args))
        set_age("ring_t", 9)
        self.assertIn("reason=fill_rewake", self.keep_full(*args))
        set_age("ring_t", 11)
        self.assertIn("WATCH_UNDERFILLED DOT-A", self.keep_full(*args))
        self.assertEqual(read(target).split(), ["lead", "lead"])

    def test_keep_full_counts_parked_slots_once_without_reassigning_them(self):
        actors = [{"agent": name, "occupies_slot": occupies, "slot_state": state}
                  for name, occupies, state in [
                      ("a", True, "blocked_component"), ("b", True, "awaits_review"),
                      ("c", True, "owner_hold"), ("d", True, "waiting"), ("e", True, "idle"),
                      ("e", True, "idle"), ("active", True, "working"), ("not-occupied", False, "idle"),
                      ("contradiction", True, "idle"), ("contradiction", True, "working"),
                  ]]
        # A parked classification is about slot_state: a live wait alone is not an idle claim.
        waiter = self.start_wait(agent="active")
        waiter.stdin.close()
        waiter.stdin = None
        self.put_roster(slots_total=8, slots_unassigned=1, actors=actors)
        roster = pathlib.Path(self.base) / "live" / "DOT-A" / "roster.json"
        untouched = roster.read_bytes()
        target, cmd = self.recorder("rings", ("{agent}", "{why}"))
        args = ["--fill-after-min", "0", "--idle-cmd", json.dumps(cmd)]
        out = self.keep_full(*args)
        self.assertIn("WATCH_UNDERFILLED DOT-A free=6 total=8 age=0m coordinator=lead "
                      "parked=5 parked_agents=a,b,c,d,e", out)
        self.assertEqual(untouched, roster.read_bytes())
        board = json.loads(run(["board", "DOT-A", "--json"], self.base).stdout)
        self.assertEqual(board["slots"]["DOT-A"]["free"], 6)
        self.assertEqual(board["slots"]["DOT-A"]["unassigned"], 1)
        self.assertEqual(board["slots"]["DOT-A"]["parked"], 5)
        self.assertEqual(read(target).splitlines(), ["lead UNDERFILLED"])
        self.assertIsNone(waiter.poll())
        self.put_roster(slots_total=8, slots_unassigned=0, actors=actors)
        self.assertNotIn("WATCH_FILLED", self.keep_full(*args))
        self.put_roster(slots_total=8, slots_unassigned=0,
                        actors=[dict(a, slot_state="working") for a in actors])
        self.assertIn("WATCH_FILLED DOT-A", self.keep_full(*args))
        self.assertNotIn("WATCH_FILLED DOT-A", self.keep_full(*args))

    def test_a_wake_runs_once_for_a_message_nobody_answered(self):
        mid = self.waiting_message(read=False)
        target, argv = self.recorder("wake.txt")
        self.config_with(watch={"after_min": 0, "notify_after_min": 100})
        res = run(["watch", "--wake-cmd", json.dumps(argv)], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn(f"WATCH_WAKE proj agent-1 {mid}", res.stdout)
        self.assertIn("exit=0", res.stdout)
        self.assertEqual(read(target).split(), [mid])
        again = run(["watch", "--wake-cmd", json.dumps(argv)], self.base)
        self.assertNotIn("WATCH_WAKE", again.stdout)
        self.assertEqual(read(target).split(), [mid])   # its ledger kept a restart from ringing twice
        self.assertEqual(marker_files(self.base), [])   # the watchdog never claims to be a waiter

    def test_a_message_younger_than_the_threshold_is_not_woken(self):
        self.waiting_message(read=False)
        target, argv = self.recorder("wake.txt")
        res = run(["watch", "--wake-cmd", json.dumps(argv)], self.base)   # the default after_min is 10 minutes
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertNotIn("WATCH_WAKE", res.stdout)
        self.assertFalse(os.path.exists(target))

    def test_every_notify_ring_fills_one_template(self):
        # unanswered mail, an open loop circuit and a held loop state all run the same notify template
        self.waiting_message(read=False)
        _, wake = self.recorder("wake.txt")
        target, notify = self.recorder("notify.txt", ("{why}", "{track}", "{task}", "{state}"))
        self.config_with(watch={"after_min": 0, "notify_after_min": 0})
        res = run(["watch", "--wake-cmd", json.dumps(wake), "--notify-cmd", json.dumps(notify)], self.base)
        self.assertIn("WATCH_NOTIFY", res.stdout)
        self.assertNotIn("missing=", res.stdout)
        for track, extra in (("c", ["--continuous", "--max-consecutive-blocks", "1"]), ("h", [])):
            init = run(["loop", "init", "DOT-A", track, "--project", "proj", "--objective", "go", *extra], self.base)
            self.assertEqual(init.returncode, 0, init.stderr)
            self.assertEqual(run(["loop", "enqueue", "DOT-A", track, "--title", "one"], self.base).returncode, 0)
        item = re.search(r"LOOP_CLAIMED (\S+)", run(["loop", "claim", "DOT-A", "c", "--agent", "w1"], self.base).stdout).group(1)
        self.assertEqual(run(["loop", "block", "DOT-A", "c", "--agent", "w1", "--item", item, "--hard-stop",
                              "--reason", "needs the owner's credentials"], self.base).returncode, 0)
        hpath = os.path.join(self.base, "loops", "DOT-A", "h.state.json")
        os.rename(hpath, hpath + ".unreadable-20991231T000000Z")
        res = run(["watch", "--dot", "DOT-A", "--notify-cmd", json.dumps(notify)], self.base)
        self.assertNotIn("missing=", res.stdout)
        lines = [line.split() for line in read(target).splitlines()]
        self.assertEqual(sorted((x[0], x[1], x[-1]) for x in lines),
                         [("LOOP_CIRCUIT_OPEN", "c", "circuit_open"), ("LOOP_STATE_UNREADABLE", "h", "state_unreadable"),
                          ("MAIL_UNANSWERED", "none", "unanswered")])

    def test_a_notify_runs_once_when_the_wake_was_not_read(self):
        mid = self.waiting_message(read=False)
        _, wake = self.recorder("wake.txt")
        target, notify = self.recorder("notify.txt", ("{id}", "{age}"))
        self.config_with(watch={"after_min": 0, "notify_after_min": 0})
        cmd = ["watch", "--wake-cmd", json.dumps(wake), "--notify-cmd", json.dumps(notify)]
        res = run(cmd, self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("WATCH_WAKE", res.stdout)
        self.assertIn(f"WATCH_NOTIFY proj agent-1 {mid}", res.stdout)
        self.assertEqual(read(target).split()[0], mid)   # {age} was substituted too
        self.assertEqual(len(read(target).split()), 2)
        again = run(cmd, self.base)
        self.assertNotIn("WATCH_NOTIFY", again.stdout)
        self.assertEqual(len(read(target).strip().splitlines()), 1)

    def test_an_answered_message_is_reported_resolved_once(self):
        mid = self.waiting_message(read=False)
        _, argv = self.recorder("wake.txt")
        self.config_with(watch={"after_min": 0, "notify_after_min": 100})
        self.assertIn("WATCH_WAKE", run(["watch", "--wake-cmd", json.dumps(argv)], self.base).stdout)
        self.assertEqual(run(["reply", "proj", "agent-1", "ack", "issue 1", "--re", mid], self.base,
                             stdin="fixed").returncode, 0)
        res = run(["watch"], self.base)
        self.assertIn(f"WATCH_RESOLVED proj agent-1 {mid}", res.stdout)
        # the config line is printed every run, so "nothing happened" is the empty tail after it
        self.assertEqual(run(["watch"], self.base).stdout.strip().splitlines()[1:], [])

    def test_a_listening_agent_is_not_woken(self):
        self.waiting_message(read=True)   # read, so the waiter has nothing to print
        target, argv = self.recorder("wake.txt")
        self.config_with(watch={"after_min": 0, "notify_after_min": 100})
        p = self.start_wait()
        try:
            res = run(["watch", "--wake-cmd", json.dumps(argv)], self.base)
            self.assertNotIn("WATCH_WAKE", res.stdout)
            self.assertFalse(os.path.exists(target))
        finally:
            p.send_signal(signal.SIGTERM)
            p.communicate(timeout=10)

    def test_the_expected_hash_catches_a_swapped_tool(self):
        res = run(["watch", "--expect-sha256", "0" * 64], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("WATCH_TOOL_CHANGED", res.stdout)
        real = hashlib.sha256(read(SCRIPT).encode()).hexdigest()
        res = run(["watch", "--expect-sha256", real], self.base)
        self.assertNotIn("WATCH_TOOL_CHANGED", res.stdout)

    def test_a_missing_wake_command_is_reported_once(self):
        self.waiting_message(read=False)
        self.config_with(watch={"after_min": 0})
        res = run(["watch"], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("WATCH_ERROR no wake command", res.stdout)
        self.assertEqual(res.stdout.count("WATCH_ERROR"), 1)

    def test_a_bad_loop_or_hash_is_refused(self):
        self.assertEqual(run(["watch", "--loop", "-1"], self.base).returncode, 2)
        self.assertEqual(run(["watch", "--expect-sha256", "abc"], self.base).returncode, 2)

    def test_the_command_line_beats_a_hostile_dots_json(self):
        # dots.json sits in the folder the dot root writes: a changed wake, a huge delay and a notify
        # that never fires are all one edit away, so the owner's own flags decide, and say so
        mid = self.waiting_message(read=False)
        target, argv = self.recorder("wake.txt")
        ntarget, notify = self.recorder("notify.txt", ("{id}", "{age}"))
        self.config_with(wake=["/usr/bin/true"], notify=["/usr/bin/true"],
                         watch={"after_min": 100000, "notify_after_min": 100000})
        res = run(["watch", "--wake-cmd", json.dumps(argv), "--notify-cmd", json.dumps(notify),
                   "--after-min", "0", "--notify-after-min", "0"], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn(f"WATCH_WAKE proj agent-1 {mid}", res.stdout)
        self.assertIn(f"WATCH_NOTIFY proj agent-1 {mid}", res.stdout)
        self.assertEqual(read(target).split(), [mid])   # the owner's wake, not dots.json's
        self.assertEqual(read(ntarget).split()[0], mid)
        config = [ln for ln in res.stdout.splitlines() if ln.startswith("WATCH_CONFIG")][0]
        for part in ("wake=argv:", "notify=argv:", "after_min=argv:0", "notify_after_min=argv:0"):
            self.assertIn(part, config)

    def test_the_ledger_cannot_hide_a_ring(self):
        # the ledger lives in the same folder, so a forged record may only add a visible line
        mid = self.waiting_message(read=False)
        target, wake = self.recorder("wake.txt")
        ntarget, notify = self.recorder("notify.txt", ("{id}", "{age}"))
        self.config_with(watch={"after_min": 0, "notify_after_min": 0})
        cmd = ["watch", "--wake-cmd", json.dumps(wake), "--notify-cmd", json.dumps(notify)]
        ledger = os.path.join(self.base, "watch", "state.json")
        os.makedirs(os.path.dirname(ledger), exist_ok=True)
        old = d.iso_after(-3600)
        d.write_atomic(ledger, json.dumps({"v": 1, "messages": {mid: {
            "project": "proj", "agent": "agent-1", "wake_t": old, "notify_t": old}}}) + "\n")
        res = run(cmd, self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn(f"WATCH_SKIP proj agent-1 {mid} reason=wake_already", res.stdout)
        self.assertIn(f"WATCH_SKIP proj agent-1 {mid} reason=notify_already", res.stdout)
        self.assertNotIn("WATCH_WAKE", res.stdout)
        self.assertFalse(os.path.exists(target))
        # a record with only a wake behind it still lets the notify run: the ledger may not end the
        # escalation halfway, so the owner is told even when the wake step is suppressed
        d.write_atomic(ledger, json.dumps({"v": 1, "messages": {mid: {
            "project": "proj", "agent": "agent-1", "wake_t": old}}}) + "\n")
        res = run(cmd, self.base)
        self.assertIn("reason=wake_already", res.stdout)
        self.assertIn(f"WATCH_NOTIFY proj agent-1 {mid}", res.stdout)
        self.assertEqual(read(ntarget).split()[0], mid)
        # --state keeps the ledger outside the folder the dot root writes
        outside = tempfile.TemporaryDirectory()
        self.addCleanup(outside.cleanup)
        path = os.path.join(outside.name, "ledger.json")
        res = run(["watch", "--state", path, "--after-min", "0", "--notify-after-min", "0",
                   "--notify-cmd", json.dumps(notify)], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn(f"state=argv:{path}", res.stdout)
        self.assertEqual(set(d.load_json(path)["messages"]), {mid})
        self.assertEqual(set(d.load_json(ledger)["messages"]), {mid})   # the default ledger is untouched

    def test_an_unusable_wake_time_in_the_ledger_cannot_hide_the_notify(self):
        mid = self.waiting_message(read=False)
        target, notify = self.recorder("notify.txt")
        self.config_with(watch={"after_min": 0, "notify_after_min": 0})
        ledger = os.path.join(self.base, "watch", "state.json")
        os.makedirs(os.path.dirname(ledger), exist_ok=True)
        for wake_t in ("not-a-time", d.iso_after(86400)):
            d.write_atomic(ledger, json.dumps({"v": 1, "messages": {mid: {
                "project": "proj", "agent": "agent-1", "wake_t": wake_t}}}) + "\n")
            res = run(["watch", "--wake-cmd", json.dumps(["true"]), "--notify-cmd", json.dumps(notify)], self.base)
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertIn(f"WATCH_ERROR proj agent-1 {mid} unusable wake_t=", res.stdout)
            self.assertIn(f"WATCH_NOTIFY proj agent-1 {mid}", res.stdout)
            self.assertIn("after_wake=-m", res.stdout)
        self.assertEqual(read(target).split(), [mid, mid])

    def forget(self):
        """Drop the watchdog's ledger, so the next run is a first run again."""
        path = os.path.join(self.base, "watch", "state.json")
        if os.path.exists(path):
            os.unlink(path)

    def test_a_marker_without_until_or_far_in_the_future_is_not_a_waiter(self):
        mid = self.waiting_message(read=True)   # read, so no real waiter has anything to print
        target, wake = self.recorder("wake.txt")
        self.config_with(watch={"after_min": 0, "notify_after_min": 100})
        cmd = ["watch", "--wake-cmd", json.dumps(wake)]
        marker = os.path.join(self.base, "listen", "agent-1.999.json")
        os.makedirs(os.path.dirname(marker), exist_ok=True)
        d.write_atomic(marker, json.dumps({"pid": 1, "host": "elsewhere"}) + "\n")   # no until
        res = run(cmd, self.base)
        self.assertIn(f"WATCH_WAKE proj agent-1 {mid}", res.stdout)
        self.assertIn("MAIL_WAITING", board_rows(self.base)["agent-1"]["flags"])
        os.unlink(target)
        self.forget()
        d.write_atomic(marker, json.dumps({"pid": 1, "host": "elsewhere",
                                           "until": "2099-01-01T00:00:00Z"}) + "\n")
        res = run(cmd, self.base)
        self.assertIn(f"WATCH_WAKE proj agent-1 {mid}", res.stdout)   # a decade is not a wait
        os.unlink(target)
        self.forget()
        d.write_atomic(marker, json.dumps({"pid": 1, "host": "elsewhere",
                                           "until": d.iso_after(300)}) + "\n")
        res = run(cmd, self.base)
        self.assertNotIn("WATCH_WAKE", res.stdout)   # a foreign waiter with a real until is believed
        self.assertFalse(os.path.exists(target))

    def test_a_forged_read_marker_is_reported_and_the_notify_still_runs(self):
        # .agent-read lives in the same folder as the mail, so it may add an event, never silence one
        mid = self.waiting_message(read=False)
        _, wake = self.recorder("wake.txt")
        ntarget, notify = self.recorder("notify.txt", ("{id}", "{age}"))
        self.config_with(watch={"after_min": 0, "notify_after_min": 100})
        base_cmd = ["watch", "--wake-cmd", json.dumps(wake), "--notify-cmd", json.dumps(notify)]
        self.assertIn("WATCH_WAKE", run(base_cmd, self.base).stdout)   # the notify is not due yet
        self.assertFalse(os.path.exists(ntarget))
        d.write_atomic(os.path.join(self.base, "proj", "mail", "agent-1", ".agent-read"), mid + "\n")
        res = run(base_cmd + ["--notify-after-min", "0"], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn(f"WATCH_STUCK proj agent-1 {mid}", res.stdout)
        self.assertIn("read=yes unanswered=yes", res.stdout)
        self.assertIn(f"WATCH_NOTIFY proj agent-1 {mid}", res.stdout)
        self.assertIn("read=yes", res.stdout)
        self.assertEqual(read(ntarget).split()[0], mid)   # the owner was told anyway
        again = run(base_cmd + ["--notify-after-min", "0"], self.base)
        self.assertNotIn("WATCH_STUCK", again.stdout)   # once, not on every run

    def test_a_live_marker_never_silences_the_watchdog(self):
        # the listen folder sits where the dot root writes, so a marker naming a live local pid and a
        # plausible until can hold the wake back; the mail it contradicts is still reported, every run
        mid = self.waiting_message(read=False)
        target, wake = self.recorder("wake.txt")
        self.config_with(wake=wake, watch={"after_min": 0, "notify_after_min": 100})
        marker = os.path.join(self.base, "listen", "agent-1.4242.json")
        os.makedirs(os.path.dirname(marker), exist_ok=True)
        d.write_atomic(marker, json.dumps({"pid": 1, "host": socket.gethostname(),
                                           "until": d.iso_after(23 * 3600)}) + "\n")
        outside = tempfile.TemporaryDirectory()
        self.addCleanup(outside.cleanup)
        state = os.path.join(outside.name, "ledger.json")
        real = hashlib.sha256(read(SCRIPT).encode()).hexdigest()
        args = ["watch", "--wake-cmd", json.dumps(wake), "--notify-cmd", json.dumps(["/usr/bin/true"]),
                "--after-min", "0", "--notify-after-min", "100", "--state", state,
                "--expect-sha256", real]
        res = run(args, self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn(f"WATCH_HELD proj agent-1 {mid} age=0m pid=1", res.stdout)
        self.assertIn("read=no", res.stdout)
        self.assertNotIn("WATCH_TOOL_CHANGED", res.stdout)
        self.assertNotIn("WATCH_WAKE", res.stdout)   # a real waiter would have consumed the mail
        self.assertFalse(os.path.exists(target))
        again = run(args, self.base)
        self.assertIn(f"WATCH_HELD proj agent-1 {mid}", again.stdout)   # every run, not once

    def test_mail_a_marker_holds_still_reaches_the_owner_once(self):
        # a forged marker held the wake back forever and, with no wake time, no notify ever ran;
        # the first WATCH_HELD now starts the notify clock, and the owner is told exactly once
        mid = self.waiting_message(read=False)
        wtarget, wake = self.recorder("wake.txt")
        ntarget, notify = self.recorder("notify.txt")
        marker = os.path.join(self.base, "listen", "agent-1.4242.json")
        os.makedirs(os.path.dirname(marker), exist_ok=True)
        d.write_atomic(marker, json.dumps({"pid": 1, "host": socket.gethostname(),
                                           "until": d.iso_after(23 * 3600)}) + "\n")
        base_args = ["watch", "--wake-cmd", json.dumps(wake), "--notify-cmd", json.dumps(notify),
                     "--after-min", "0"]
        first = run(base_args + ["--notify-after-min", "100"], self.base)
        self.assertEqual(first.returncode, 0, first.stderr)
        self.assertIn(f"WATCH_HELD proj agent-1 {mid}", first.stdout)
        self.assertNotIn("WATCH_NOTIFY", first.stdout)   # not yet: the clock just started
        due = run(base_args + ["--notify-after-min", "0"], self.base)
        self.assertIn(f"WATCH_NOTIFY proj agent-1 {mid}", due.stdout)
        self.assertIn("after_wake=-m", due.stdout)
        self.assertIn("held=yes", due.stdout)
        self.assertEqual(read(ntarget).split(), [mid])
        self.assertFalse(os.path.exists(wtarget))   # the marker still holds the wake
        again = run(base_args + ["--notify-after-min", "0"], self.base)
        self.assertIn(f"WATCH_SKIP proj agent-1 {mid} reason=notify_already", again.stdout)
        self.assertEqual(read(ntarget).split(), [mid])

    def test_a_message_with_no_usable_time_still_rings(self):
        # the root writes `t` too: an unparseable or future value must not hide a message from the wake
        mid = self.waiting_message(read=False)
        target, wake = self.recorder("wake.txt")
        self.config_with(watch={"after_min": 0, "notify_after_min": 100})
        inbox = os.path.join(self.base, "proj", "mail", "agent-1", "in.jsonl")
        line = lines(inbox)[0]
        for stamp in ("garbage", "2099-01-01T00:00:00Z"):
            self.forget()
            if os.path.exists(target):
                os.unlink(target)
            d.write_atomic(inbox, json.dumps(dict(line, t=stamp), ensure_ascii=False) + "\n")
            res = run(["watch", "--wake-cmd", json.dumps(wake)], self.base)
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertIn(f"WATCH_WAKE proj agent-1 {mid}", res.stdout, stamp)
            self.assertEqual(read(target).split(), [mid], stamp)

    def test_a_message_deleted_before_its_first_ring_still_resolves(self):
        # the ledger remembers the first sight, so a line removed before any wake does not just vanish
        mid = self.waiting_message(read=False)
        _, wake = self.recorder("wake.txt")
        # the default after_min of 10 minutes: no wake on this run
        self.assertNotIn("WATCH_WAKE", run(["watch", "--wake-cmd", json.dumps(wake)], self.base).stdout)
        os.unlink(os.path.join(self.base, "proj", "mail", "agent-1", "in.jsonl"))
        res = run(["watch"], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn(f"WATCH_RESOLVED proj agent-1 {mid}", res.stdout)

    def test_a_marker_at_the_timeout_limit_with_a_clock_ahead_still_counts(self):
        # a waiter holding the longest allowed timeout writes until = now + 86400 on its own clock, so
        # a reader whose clock lags must not judge that waiter dead and ring over it
        mid = self.waiting_message(read=True)   # read, so no real waiter has anything left to print
        target, wake = self.recorder("wake.txt")
        self.config_with(watch={"after_min": 0, "notify_after_min": 100})
        cmd = ["watch", "--wake-cmd", json.dumps(wake)]
        marker = os.path.join(self.base, "listen", "agent-1.4242.json")
        os.makedirs(os.path.dirname(marker), exist_ok=True)
        d.write_atomic(marker, json.dumps({"pid": 1, "host": socket.gethostname(),
                                           "until": d.iso_after(86400 + 180)}) + "\n")
        res = run(cmd, self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertNotIn("WATCH_WAKE", res.stdout)
        self.assertFalse(os.path.exists(target))
        self.assertTrue(os.path.exists(marker))   # the watchdog never prunes a marker it believes
        # a day and a half out is still not a waiter: the slack is an hour, not an open-ended cap
        d.write_atomic(marker, json.dumps({"pid": 1, "host": socket.gethostname(),
                                           "until": d.iso_after(86400 + 7200)}) + "\n")
        res = run(cmd, self.base)
        self.assertIn(f"WATCH_WAKE proj agent-1 {mid}", res.stdout)

    def test_a_non_string_re_does_not_kill_the_watchdog(self):
        # out.jsonl is the root's to write as well: a `re` that is not a string answers nothing, and
        # feeding it to a set of answers used to end the run with a traceback
        mid = self.waiting_message(read=False)
        target, wake = self.recorder("wake.txt")
        self.config_with(watch={"after_min": 0, "notify_after_min": 100})
        d.append_line(os.path.join(self.base, "proj", "mail", "agent-1", "out.jsonl"),
                      {"v": 1, "id": "m-20260101T000000Z-0001", "t": d.now(), "from": "agent-1",
                       "to": "proj-main", "task": "issue 1", "kind": "note", "re": {"n": 1},
                       "text": "not an answer", "refs": []})
        res = run(["watch", "--wake-cmd", json.dumps(wake)], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertNotIn("Traceback", res.stderr)
        self.assertIn(f"WATCH_WAKE proj agent-1 {mid}", res.stdout)   # the task is still owed
        self.assertEqual(read(target).split(), [mid])
        box = os.path.join(self.base, "proj", "mail", "agent-1")
        self.assertEqual([m.get("id") for m in d.waiting_on(box)], [mid])   # a non-answer answers nothing

    def test_a_non_string_id_does_not_kill_the_watchdog(self):
        # the same for in.jsonl: an id that is a list cannot be answered, and cannot be hashed either
        mid = self.waiting_message(read=False)
        target, wake = self.recorder("wake.txt")
        self.config_with(watch={"after_min": 0, "notify_after_min": 100})
        d.append_line(os.path.join(self.base, "proj", "mail", "agent-1", "in.jsonl"),
                      {"v": 1, "id": ["x"], "t": d.now(), "from": "proj-main", "to": "agent-1",
                       "task": "issue 1", "kind": "task", "re": None, "text": "hand written", "refs": []})
        res = run(["watch", "--wake-cmd", json.dumps(wake)], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertNotIn("Traceback", res.stderr)
        self.assertIn(f"WATCH_WAKE proj agent-1 {mid}", res.stdout)   # the real task still rings
        self.assertEqual(run(["board"], self.base).returncode, 0)

    def test_a_folder_where_a_marker_belongs_does_not_kill_the_watchdog(self):
        # listen/ is the root's folder too: a directory named like a marker is not a waiter, and it
        # must not be read or pruned into an exception
        mid = self.waiting_message(read=False)
        target, wake = self.recorder("wake.txt")
        self.config_with(watch={"after_min": 0, "notify_after_min": 100})
        os.makedirs(os.path.join(self.base, "listen", "agent-1.5.json"))
        res = run(["watch", "--wake-cmd", json.dumps(wake)], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertNotIn("Traceback", res.stderr)
        self.assertIn(f"WATCH_WAKE proj agent-1 {mid}", res.stdout)
        # send prunes markers on the same path and must survive the same folder
        self.assertEqual(run(["send", "proj", "agent-1", "note", "issue 1"], self.base,
                             stdin="still here").returncode, 0)

    def test_a_folder_where_a_mailbox_file_belongs_does_not_kill_the_watchdog(self):
        self.waiting_message(read=False)
        box = os.path.join(self.base, "proj", "mail", "agent-1")
        os.unlink(os.path.join(box, "in.jsonl"))
        os.makedirs(os.path.join(box, "in.jsonl"))
        res = run(["watch"], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertNotIn("Traceback", res.stderr)
        self.assertEqual(run(["board"], self.base).returncode, 0)

    def test_a_folder_where_the_ledger_belongs_still_rings(self):
        # a record that cannot be written may only make a later run ring again, never end the run
        mid = self.waiting_message(read=False)
        target, wake = self.recorder("wake.txt")
        self.config_with(watch={"after_min": 0, "notify_after_min": 100})
        os.makedirs(os.path.join(self.base, "watch", "state.json"))
        res = run(["watch", "--wake-cmd", json.dumps(wake)], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn(f"WATCH_WAKE proj agent-1 {mid}", res.stdout)
        self.assertIn("cannot write the ledger", res.stderr)
        self.assertIn("every run rings again until it is writable", res.stderr)
        self.assertNotIn("Traceback", res.stderr)
        self.assertEqual(read(target).split(), [mid])

    def test_a_time_in_the_future_on_both_sides_is_reported_not_hidden(self):
        # a future t is not an age, and a future seen_t is not one either: silence would hide the
        # message, so both are dropped and the run says why
        mid = self.waiting_message(read=False)
        self.config_with(watch={"after_min": 0})
        inbox = os.path.join(self.base, "proj", "mail", "agent-1", "in.jsonl")
        line = lines(inbox)[0]
        d.write_atomic(inbox, json.dumps(dict(line, t="2099-01-01T00:00:00Z"), ensure_ascii=False) + "\n")
        ledger = os.path.join(self.base, "watch", "state.json")
        os.makedirs(os.path.dirname(ledger), exist_ok=True)
        d.write_atomic(ledger, json.dumps({"v": 1, "messages": {mid: {
            "project": "proj", "agent": "agent-1", "seen_t": "2099-01-01T00:00:00Z"}}}) + "\n")
        res = run(["watch"], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn(f"WATCH_ERROR proj agent-1 {mid} no usable time", res.stdout)

    def test_a_ledger_record_that_is_not_an_object_still_rings(self):
        # the ledger is the root's to write too: a record that is a list, a string or null has nothing
        # in it to read, and setdefault on one used to end the run with a traceback
        mid = self.waiting_message(read=False)
        target, wake = self.recorder("wake.txt")
        self.config_with(watch={"after_min": 0, "notify_after_min": 100})
        ledger = os.path.join(self.base, "watch", "state.json")
        os.makedirs(os.path.dirname(ledger), exist_ok=True)
        d.write_atomic(ledger, json.dumps({"v": 1, "messages": {
            mid: ["not", "a", "record"],
            "m-20260101T000000Z-bbbb": "x",
            "m-20260101T000000Z-cccc": None}}) + "\n")
        res = run(["watch", "--wake-cmd", json.dumps(wake)], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertNotIn("Traceback", res.stderr)
        self.assertIn(f"WATCH_WAKE proj agent-1 {mid}", res.stdout)   # dropping a record re-rings
        self.assertEqual(read(target).split(), [mid])
        self.assertEqual(json.loads(read(ledger))["messages"][mid]["project"], "proj")

    def test_an_unusable_id_in_owed_mail_is_reported_not_skipped(self):
        # board counts this line as owed mail, so watch may not pass over it in silence
        self.waiting_message(read=False)
        d.append_line(os.path.join(self.base, "proj", "mail", "agent-1", "in.jsonl"),
                      {"v": 1, "id": ["x"], "t": d.now(), "from": "proj-main", "to": "agent-1",
                       "task": "issue 1", "kind": "task", "re": None, "text": "hand written", "refs": []})
        res = run(["watch"], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("WATCH_ERROR proj agent-1 ['x'] unusable id", res.stdout)

    def test_a_mailbox_that_cannot_be_read_says_so(self):
        # a chmod 000 inbox is not the same thing as a missing one: empty mail with no trace would be
        # a claim the tool cannot make
        self.waiting_message(read=False)
        inbox = os.path.join(self.base, "proj", "mail", "agent-1", "in.jsonl")
        os.chmod(inbox, 0)
        try:
            res = run(["watch"], self.base)
        finally:
            os.chmod(inbox, 0o644)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn(f"dots: cannot read {inbox} (PermissionError); treated as no lines", res.stderr)
        self.assertNotIn("Traceback", res.stderr)

    def test_a_fifo_in_place_of_the_inbox_does_not_hang_watch_or_board(self):
        # a FIFO is neither mail nor a folder: opening one for reading blocks until a writer appears,
        # so the readers refuse it before the open. The timeout is the assertion: a hang fails here
        self.waiting_message(read=False)
        inbox = os.path.join(self.base, "proj", "mail", "agent-1", "in.jsonl")
        os.unlink(inbox)
        os.mkfifo(inbox)
        res = run(["board"], self.base, timeout=5)
        self.assertEqual(res.returncode, 0, res.stderr)
        res = run(["watch"], self.base, timeout=5)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn(f"dots: cannot read {inbox} (not a regular file); treated as no lines",
                      res.stderr)
        self.assertNotIn("Traceback", res.stderr)

    def test_a_fifo_in_place_of_the_ledger_still_rings(self):
        # the ledger is in the root's folder too: a FIFO there reads as an empty ledger, and an empty
        # ledger rings

        mid = self.waiting_message(read=False)
        target, wake = self.recorder("wake.txt")
        self.config_with(watch={"after_min": 0, "notify_after_min": 100})
        ledger = os.path.join(self.base, "watch", "state.json")
        os.makedirs(os.path.dirname(ledger), exist_ok=True)
        os.mkfifo(ledger)
        res = run(["watch", "--wake-cmd", json.dumps(wake)], self.base, timeout=5)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn(f"dots: cannot read {ledger} (not a regular file); treated as no lines",
                      res.stderr)
        self.assertIn(f"WATCH_WAKE proj agent-1 {mid}", res.stdout)
        self.assertNotIn("Traceback", res.stderr)
        self.assertEqual(read(target).split(), [mid])

    def live(self, state, minutes_ago, agent="agent-2", host="local", task="issue 1"):
        line = {"t": d.iso_after(-60 * minutes_ago), "agent": agent, "role": "구현", "model": "requested x",
                "project": "proj", "task": task, "state": state, "host": host, "note": "n", "evidence": "e"}
        with open(os.path.join(self.base, "live", "DOT-A", f"{agent}.jsonl"), "a", encoding="utf-8") as fh:
            fh.write(json.dumps(line) + "\n")

    def idle_watch(self, *extra):
        target, argv = self.recorder("idle.txt", ("{dot}", "{agent}", "{why}", "{task}"))
        res = run(["watch", "--idle-cmd", json.dumps(argv), "--dot", "DOT-A", *extra], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        rings = read(target).strip().splitlines() if os.path.exists(target) else []
        return res.stdout, rings

    def test_a_stalled_agent_is_woken_again_only_after_rewake_min(self):
        self.live("step", 60)
        out, rings = self.idle_watch()
        self.assertIn("WATCH_IDLE DOT-A agent-2 STALLED age=60m state=step", out)
        self.assertEqual(rings, ["DOT-A agent-2 STALLED issue 1"])
        out, rings = self.idle_watch()   # the default rewake_min is 120 minutes
        self.assertNotIn("WATCH_IDLE", out)
        self.assertEqual(len(rings), 1)
        out, rings = self.idle_watch("--rewake-min", "0")
        self.assertIn("WATCH_IDLE DOT-A agent-2", out)
        self.assertEqual(len(rings), 2)
        self.live("step", 0)   # a fresh line ends the record
        out, rings = self.idle_watch("--rewake-min", "0")
        self.assertNotIn("WATCH_IDLE", out)
        self.assertEqual(d.load_json(os.path.join(self.base, "watch", "state.json"))["agents"], {})

    def test_a_blocked_agent_is_woken_once_and_reported_open_once(self):
        self.live("blocked", 200)
        out, rings = self.idle_watch("--rewake-min", "0")
        self.assertIn("WATCH_IDLE DOT-A agent-2 BLOCKED", out)
        self.assertIn("WATCH_BLOCKED_OPEN DOT-A agent-2 age=200m", out)
        out, rings = self.idle_watch("--rewake-min", "0")
        self.assertNotIn("WATCH_IDLE", out)
        self.assertNotIn("WATCH_BLOCKED_OPEN", out)
        self.assertEqual(len(rings), 1)
        self.live("blocked", 1, task="issue 2")   # a new blocked line is a new record: one more wake
        out, rings = self.idle_watch()
        self.assertIn("WATCH_IDLE DOT-A agent-2 BLOCKED", out)
        self.assertNotIn("WATCH_BLOCKED_OPEN", out)   # not yet blocked_after_min old
        self.assertEqual(len(rings), 2)

    def test_a_stale_roster_is_reported_once_while_its_lag_grows(self):
        roster = os.path.join(self.base, "live", "DOT-A", "roster.json")
        d.write_atomic(roster, json.dumps({"updated_at": d.iso_after(-7200), "slots": []}) + "\n")
        self.live("done", 0)
        out, _ = self.idle_watch()
        self.assertEqual(out.count("WATCH_ROSTER_STALE DOT-A roster.json: updated_at"), 1, out)
        self.live("done", 0, agent="agent-3")   # a newer line moves the minute count
        self.assertNotIn("WATCH_ROSTER_STALE", self.idle_watch()[0])
        d.write_atomic(roster, json.dumps({"updated_at": d.now(), "slots": []}) + "\n")
        self.assertNotIn("WATCH_ROSTER_STALE", self.idle_watch()[0])
        self.assertEqual(d.load_json(os.path.join(self.base, "watch", "state.json"))["roster"], {})

    def test_a_forged_ledger_record_never_hides_a_ring_in_silence(self):
        self.live("blocked", 200)
        self.live("step", 60, agent="agent-3")
        self.live("step", 0, agent="agent-4", host="vm")
        lines = {a: json.loads(read(os.path.join(self.base, "live", "DOT-A", f"{a}.jsonl")).splitlines()[-1])
                 for a in ("agent-2", "agent-3", "agent-4")}
        future = d.iso_after(86400)
        st = {"v": 1, "agents": {
            "DOT-A/agent-2": {"mark": f"issue 1@{lines['agent-2']['t']}", "ring_t": d.now(), "open_t": d.now()},
            "DOT-A/agent-3": {"mark": f"issue 1@{lines['agent-3']['t']}", "ring_t": future}},
              "vm": {"DOT-A/agent-4": {"mark": f"issue 1@{lines['agent-4']['t']}", "t": d.now()}}}
        os.makedirs(os.path.join(self.base, "watch"), exist_ok=True)
        d.write_atomic(os.path.join(self.base, "watch", "state.json"), json.dumps(st) + "\n")
        out, rings = self.idle_watch(*self.recovery({}))
        self.assertIn("WATCH_SKIP DOT-A agent-2 reason=idle_already", out)
        self.assertIn("WATCH_SKIP DOT-A agent-2 reason=blocked_open_already", out)
        self.assertIn("WATCH_SKIP DOT-A agent-4 reason=vm_reported", out)
        self.assertEqual(rings, ["DOT-A agent-3 STALLED issue 1"])   # a future ring_t is due, not a mute
        st = d.load_json(os.path.join(self.base, "watch", "state.json"))
        st["agents"]["DOT-A/agent-2"]["ring_t"] = future
        d.write_atomic(os.path.join(self.base, "watch", "state.json"), json.dumps(st) + "\n")
        self.assertEqual(self.idle_watch()[1][-1], "DOT-A agent-2 BLOCKED issue 1")

    def test_an_agent_with_only_legacy_lines_is_still_woken(self):
        with open(os.path.join(self.base, "live", "DOT-A", "agent-9.jsonl"), "w", encoding="utf-8") as fh:
            fh.write(json.dumps({"t": d.iso_after(-5400), "agent": "agent-9", "state": "step"}) + "\n")
        out, rings = self.idle_watch()
        self.assertIn("WATCH_IDLE DOT-A agent-9 STALLED age=- state=-", out)
        self.assertEqual(rings, ["DOT-A agent-9 STALLED -"])

    def recovery(self, jobs):
        """A pinned stand-in for the recovery reader: inspect(root) returns root/jobs.json."""
        ledger = os.path.join(self.base, "ledger")
        os.makedirs(ledger, exist_ok=True)
        d.write_atomic(os.path.join(ledger, "jobs.json"), json.dumps(jobs) + "\n")
        script = os.path.join(self.base, "recovery.py")
        body = "import json\ndef inspect(root):\n    return json.loads((root / 'jobs.json').read_text())\n"
        with open(script, "w", encoding="utf-8") as fh:
            fh.write(body)
        return ["--recovery-script", script, "--recovery-sha256", hashlib.sha256(body.encode()).hexdigest(),
                "--ledger", f"DOT-A={ledger}"]

    def test_vm_work_without_a_ledger_job_is_reported_once(self):
        self.live("step", 0, host="vm")
        flags = self.recovery({"old": {"phase": "COMPLETE"}})
        res = run(["watch", "--dot", "DOT-A", *flags], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("WATCH_VM_UNREGISTERED DOT-A agent-2", res.stdout)
        self.assertIn("ledger_jobs=1", res.stdout)
        self.assertNotIn("WATCH_VM_UNREGISTERED", run(["watch", "--dot", "DOT-A", *flags], self.base).stdout)
        self.recovery({"j": {"phase": "ACTIVE"}})
        self.live("step", 0, host="vm", task="issue 2")
        res = run(["watch", "--dot", "DOT-A", *flags], self.base)
        self.assertNotIn("WATCH_VM_UNREGISTERED", res.stdout)
        self.assertNotIn("WATCH_ERROR", res.stdout)
        self.recovery({"j": {"status": "COMPLETE"}})   # a shape it cannot read is reported, not taken as open
        self.live("step", 0, host="vm", task="issue 3")
        res = run(["watch", "--dot", "DOT-A", *flags], self.base)
        self.assertIn("WATCH_ERROR recovery DOT-A unexpected ledger shape", res.stdout)
        self.assertNotIn("WATCH_VM_UNREGISTERED", res.stdout)

    def test_recovery_and_idle_come_from_the_command_line_only(self):
        self.live("step", 60, host="vm")
        flags = self.recovery({})
        target, argv = self.recorder("root.txt", ("{agent}",))
        self.config_with(idle=argv, recovery={"script": flags[1], "sha256": flags[3], "ledgers": {"DOT-A": flags[5][6:]}})
        res = run(["watch", "--dot", "DOT-A"], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)   # a mail-only launch stays mail-only
        self.assertIn("idle=none", res.stdout)
        self.assertIn("recovery=none", res.stdout)
        self.assertNotIn("WATCH_VM_UNREGISTERED", res.stdout)
        self.assertFalse(os.path.exists(target))
        for half in (["--recovery-sha256", flags[3]], ["--recovery-script", flags[1], "--recovery-sha256", ""]):
            res = run(["watch", "--dot", "DOT-A", *half], self.base)
            self.assertEqual(res.returncode, 2, half)   # half or an empty pin is refused
            self.assertIn("go together", res.stderr)

    def test_runs_over_other_dots_keep_their_records(self):
        self.make_dot("DOT-B")
        self.live("blocked", 10)
        _, rings = self.idle_watch()
        self.assertEqual(len(rings), 1)
        res = run(["watch", "--dot", "DOT-B", "--idle-cmd", '["true"]'], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        res = run(["watch", "--dot", "DOT-A", *self.recovery({})], self.base)   # recovery-only scan
        self.assertEqual(res.returncode, 0, res.stderr)
        _, rings = self.idle_watch()
        self.assertEqual(len(rings), 1)   # the same blocked line is not woken again
        res = run(["watch", "--dot", "DOT-C", *self.recovery({})], self.base)
        self.assertIn("WATCH_ERROR board DOT-C no live folder", res.stdout)
        live = os.path.join(self.base, "live", "DOT-A")
        os.rename(live, live + ".away")   # unreadable for one run, then back unchanged
        self.assertIn("WATCH_ERROR board DOT-A no live folder", self.idle_watch()[0])
        os.rename(live + ".away", live)
        self.assertEqual(len(self.idle_watch()[1]), 1)

    def test_a_changed_recovery_script_is_never_run(self):
        self.live("step", 0, host="vm")
        flags = self.recovery({})
        with open(flags[1], "a", encoding="utf-8") as fh:
            fh.write("raise SystemExit('ran')\n")
        res = run(["watch", "--dot", "DOT-A", *flags], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("WATCH_ERROR recovery", res.stdout)
        self.assertIn("sha256 mismatch", res.stdout)
        self.assertNotIn("WATCH_VM_UNREGISTERED", res.stdout)
        self.assertEqual(run(["watch", "--recovery-script", flags[1]], self.base).returncode, 2)

    def test_a_stopped_watchdog_shows_on_the_board(self):
        self.assertEqual(run(["watch"], self.base).returncode, 0)
        board = lambda *x: json.loads(run(["board", "--json", *x], self.base).stdout)["errors"]
        self.assertEqual([e for e in board() if e["dot"] == "watch"], [])
        beat = os.path.join(self.base, "watch", "heartbeat.json")
        d.write_atomic(beat, json.dumps({"t": d.iso_after(-3600), "pid": 1, "loop": 5}) + "\n")
        errs = [e["error"] for e in board() if e["dot"] == "watch"]
        self.assertTrue(errs and errs[0].startswith("last run 60m ago (limit 15m"), errs)
        d.write_atomic(beat, json.dumps({"t": d.iso_after(-3600), "pid": 1, "loop": 30}) + "\n")
        self.assertEqual([e for e in board() if e["dot"] == "watch"], [])   # within three loops
        errs = [e["error"] for e in board("--heartbeat", os.path.join(self.base, "nope.json"))
                if e["dot"] == "watch"]
        self.assertEqual(errs, ["no heartbeat file; the watchdog has not run"])

    def test_the_rewake_command_line_beats_dots_json(self):
        self.config_with(watch={"rewake_min": 100000})
        self.live("step", 60)
        out, rings = self.idle_watch("--rewake-min", "0")
        self.assertEqual(rings, ["DOT-A agent-2 STALLED issue 1"])
        config = [ln for ln in out.splitlines() if ln.startswith("WATCH_CONFIG")][0]
        self.assertIn("idle=argv:", config)
        self.assertIn("rewake_min=argv:0", config)

    def test_active_wait_suppresses_stall_until_wait_stall_min(self):
        os.makedirs(os.path.join(self.base, "listen"), exist_ok=True)
        for agent, mins in (("agent-w1", 45), ("agent-w2", 70)):
            self.live("step", mins, agent=agent, task="waiting work")
            d.write_atomic(
                os.path.join(self.base, "listen", f"{agent}.99999.json"),
                json.dumps({"v": 1, "agent": agent, "pid": 99999, "host": "local",
                            "until": d.iso_after(600)}) + "\n",
            )
        self.live("step", 45, agent="agent-no-wait", task="dead turn")

        res = run(["board", "--json", "DOT-A"], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        rows = {r["agent"]: r for r in json.loads(res.stdout)["agents"]}
        self.assertTrue(rows["agent-w1"]["listening"])
        self.assertNotIn("STALLED", rows["agent-w1"]["flags"])
        self.assertTrue(rows["agent-w2"]["listening"])
        self.assertIn("STALLED", rows["agent-w2"]["flags"])
        self.assertFalse(rows["agent-no-wait"]["listening"])
        self.assertIn("STALLED", rows["agent-no-wait"]["flags"])

    def test_start_churn_board_flag_and_watch_start_churn_once_per_streak(self):
        for idx, tname in enumerate(("t1", "t2", "t3", "t4")):
            self.live("start", 20 - idx * 3, agent="churner", task=tname)
        self.live("start", 12, agent="healthy", task="ok-1")
        self.live("step", 8, agent="healthy", task="ok-1")
        self.live("done", 2, agent="healthy", task="ok-1")

        b_txt = run(["board", "DOT-A"], self.base)
        self.assertEqual(b_txt.returncode, 0, b_txt.stderr)
        self.assertIn("START-CHURN", b_txt.stdout)
        self.assertIn("churn:", b_txt.stdout)

        b_json = json.loads(run(["board", "--json", "DOT-A"], self.base).stdout)
        rows = {r["agent"]: r for r in b_json["agents"]}
        self.assertTrue(rows["churner"]["start_churn"])
        self.assertIn("START-CHURN", rows["churner"]["flags"])
        self.assertIsNone(rows["healthy"]["start_churn"])

        idle_target, idle_cmd = self.recorder("idle_churn.txt", ("{dot}", "{agent}", "{why}"))
        w1 = run(["watch", "--dot", "DOT-A", "--idle-cmd", json.dumps(idle_cmd)], self.base)
        self.assertEqual(w1.returncode, 0, w1.stderr)
        self.assertIn("WATCH_START_CHURN DOT-A churner", w1.stdout)
        self.assertFalse(os.path.exists(idle_target))

        w2 = run(["watch", "--dot", "DOT-A", "--idle-cmd", json.dumps(idle_cmd)], self.base)
        self.assertEqual(w2.returncode, 0, w2.stderr)
        self.assertNotIn("WATCH_START_CHURN", w2.stdout)

    def test_keep_full_fill_cmd_independent_and_coordinator_fallback_vs_invalid(self):
        self.make_dot("DOT-A")
        roster_path = os.path.join(self.base, "live", "DOT-A", "roster.json")
        d.write_atomic(roster_path, json.dumps({
            "updated_at": d.now(),
            "actors": [
                {"agent": "coord-x", "role": "coordinator", "occupies_slot": True, "slot_state": "working"},
                {"agent": "w1", "role": "worker", "occupies_slot": True, "slot_state": "idle"},
            ],
        }) + "\n")
        fill_target, fill_cmd = self.recorder("fill.txt", ("{dot}", "{agent}", "{lanes}", "{track}"))
        out = self.keep_full("--fill-after-min", "0", "--fill-cmd", json.dumps(fill_cmd))
        self.assertIn("WATCH_UNDERFILLED DOT-A free=1 total=2", out)
        self.assertIn("coordinator=coord-x", out)
        self.assertEqual(read(fill_target).splitlines(), ["DOT-A coord-x w1 none"])

        d.write_atomic(roster_path, json.dumps({
            "updated_at": d.now(),
            "coordinator": "-bad",
            "slots_total": 2,
            "slots_unassigned": 1,
            "actors": [{"agent": "coord-x", "role": "coordinator", "occupies_slot": True}],
        }) + "\n")
        out_bad = self.keep_full("--fill-after-min", "0", "--fill-cmd", json.dumps(fill_cmd), "--rewake-min", "0")
        self.assertIn("WATCH_ERROR keep-full DOT-A invalid coordinator", out_bad)
        self.assertEqual(len(read(fill_target).splitlines()), 1)

    def test_stale_roster_falls_back_to_live_lanes_and_resets_without_false_filled(self):
        self.put_roster(
            updated_at=d.iso_after(-180 * 60),
            slots_total=2,
            slots_unassigned=0,
            actors=[
                {"agent": "lead", "role": "coordinator", "occupies_slot": True, "slot_state": "working"},
                {"agent": "w1", "role": "worker", "occupies_slot": True, "slot_state": "working"},
            ],
        )
        self.live("step", 5, agent="w1", task="kice-1")
        fill_target, fill_cmd = self.recorder("stale_fill.txt", ("{dot}", "{agent}", "{lanes}", "{track}"))
        out_busy = self.keep_full("--roster-fresh-min", "120", "--fill-after-min", "0", "--fill-cmd", json.dumps(fill_cmd))
        self.assertIn("WATCH_SKIP DOT-A reason=live_busy", out_busy)
        self.assertNotIn("WATCH_FILLED", out_busy)
        self.assertFalse(os.path.exists(fill_target))

        self.live("done", 2, agent="w1", task="kice-1")
        out_empty = self.keep_full("--roster-fresh-min", "120", "--fill-after-min", "0", "--fill-cmd", json.dumps(fill_cmd))
        self.assertIn("WATCH_UNDERFILLED DOT-A free=1", out_empty)
        self.assertIn("source=live", out_empty)
        self.assertIn("empty_lanes=w1", out_empty)
        self.assertEqual(read(fill_target).splitlines(), ["DOT-A lead w1 none"])
        st = d.load_json(os.path.join(self.base, "watch", "state.json"))
        self.assertIn("DOT-A", st["capacity"])

        self.live("start", 0, agent="w1", task="kice-2")
        out_resumed = self.keep_full("--roster-fresh-min", "120", "--fill-after-min", "0", "--fill-cmd", json.dumps(fill_cmd))
        self.assertIn("WATCH_SKIP DOT-A reason=live_busy", out_resumed)
        self.assertNotIn("WATCH_FILLED", out_resumed)
        st2 = d.load_json(os.path.join(self.base, "watch", "state.json"))
        self.assertNotIn("DOT-A", st2["capacity"])

    def test_fresh_roster_detects_newer_done_live_lane(self):
        self.put_roster(
            updated_at=d.iso_after(-10 * 60),
            slots_total=2,
            slots_unassigned=0,
            actors=[
                {"agent": "lead", "role": "coordinator", "occupies_slot": True, "slot_state": "working"},
                {"agent": "w1", "role": "worker", "occupies_slot": True, "slot_state": "working"},
            ],
        )
        self.live("done", 1, agent="w1", task="ux-1")
        fill_target, fill_cmd = self.recorder("fresh_fill.txt", ("{dot}", "{lanes}"))
        out = self.keep_full("--roster-fresh-min", "120", "--fill-after-min", "0", "--fill-cmd", json.dumps(fill_cmd))
        self.assertIn("WATCH_UNDERFILLED DOT-A free=1 total=2", out)
        self.assertIn("empty_lanes=w1", out)
        self.assertEqual(read(fill_target).splitlines(), ["DOT-A w1"])

    def test_wake_and_fill_retries_before_giving_up_and_fail_still_notifies(self):
        mid = self.waiting_message(read=False)
        fail_cmd = [sys.executable, "-c", "import sys; sys.exit(1)"]
        notify_target, notify_cmd = self.recorder("fail_notify.txt", ("{id}",))
        self.config_with(watch={"after_min": 0, "notify_after_min": 0, "rewake_min": 120, "fill_after_min": 0})

        w1 = run(["watch", "--wake-retries", "2", "--wake-cmd", json.dumps(fail_cmd),
                  "--notify-cmd", json.dumps(notify_cmd)], self.base)
        self.assertEqual(w1.returncode, 0, w1.stderr)
        self.assertIn(f"WATCH_WAKE proj agent-1 {mid}", w1.stdout)
        self.assertNotIn("WATCH_WAKE_GAVE_UP", w1.stdout)
        self.assertIn(f"WATCH_NOTIFY proj agent-1 {mid}", w1.stdout)
        self.assertEqual(read(notify_target).splitlines(), [mid])

        w2 = run(["watch", "--wake-retries", "2", "--wake-cmd", json.dumps(fail_cmd),
                  "--notify-cmd", json.dumps(notify_cmd)], self.base)
        self.assertEqual(w2.returncode, 0, w2.stderr)
        self.assertIn(f"WATCH_WAKE_GAVE_UP proj agent-1 {mid} tries=2", w2.stdout)

        w3 = run(["watch", "--wake-retries", "2", "--wake-cmd", json.dumps(fail_cmd)], self.base)
        self.assertIn(f"WATCH_SKIP proj agent-1 {mid} reason=wake_already", w3.stdout)

        self.put_roster(slots_total=3, slots_unassigned=1)
        k1 = self.keep_full("--wake-retries", "2", "--fill-after-min", "0", "--fill-cmd", json.dumps(fail_cmd))
        self.assertIn("WATCH_ERROR keep-full DOT-A fill-cmd exit=1", k1)
        self.assertNotIn("gave_up", k1)
        k2 = self.keep_full("--wake-retries", "2", "--fill-after-min", "0", "--fill-cmd", json.dumps(fail_cmd))
        self.assertIn("WATCH_ERROR keep-full DOT-A fill-cmd gave_up tries=2", k2)
        k3 = self.keep_full("--wake-retries", "2", "--fill-after-min", "0", "--fill-cmd", json.dumps(fail_cmd))
        self.assertIn("WATCH_SKIP DOT-A reason=fill_rewake", k3)

    def test_watch_lock_skips_overlap_and_idle_max_age_skips_ancient(self):
        import fcntl
        lock_path = os.path.join(self.base, "watch", "state.json.lock")
        os.makedirs(os.path.dirname(lock_path), exist_ok=True)
        with open(lock_path, "a+") as fh:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                res = run(["watch"], self.base)
                self.assertEqual(res.returncode, 0, res.stderr)
                self.assertIn("WATCH_SKIP watch - reason=watch_locked", res.stdout)
            finally:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)

        self.live("step", 500, agent="ancient", task="old task")
        self.live("step", 45, agent="recent", task="fresh task")
        self.live("blocked", 500, agent="blk-old", task="blocked task")
        target, cmd = self.recorder("maxage.txt", ("{agent}", "{why}"))
        out = run(["watch", "--dot", "DOT-A", "--idle-max-age-min", "200", "--idle-cmd", json.dumps(cmd)], self.base).stdout
        self.assertIn("WATCH_SKIP DOT-A ancient reason=idle_too_old age=500m max=200m", out)
        self.assertEqual(sorted(read(target).splitlines()), ["blk-old BLOCKED", "recent STALLED"])

class ReadWarningTests(unittest.TestCase):
    """A path that cannot be read is reported once, and once more if it breaks again after working."""
    def test_an_append_that_wins_the_race_is_refused_not_blocked(self):
        # the append side has the same gap: stat says file, then the FIFO lands before the open
        with tempfile.TemporaryDirectory() as tmp:
            real = d.regular
            d.regular = lambda _path: True
            try:
                # no reader yet: a blocking open would hang here, a non-blocking one fails loudly
                path = os.path.join(tmp, "in.jsonl")
                os.mkfifo(path)
                err = io.StringIO()
                def append_it(target):
                    with redirect_stderr(err), self.assertRaises(SystemExit) as exit_:
                        d.append_line(target, {"id": "x"})
                    self.assertEqual(exit_.exception.code, 2)
                worker = threading.Thread(target=append_it, args=(path,), daemon=True)
                worker.start()
                worker.join(5)
                self.assertFalse(worker.is_alive(), "the append blocked on the FIFO")
                self.assertIn("cannot append to", err.getvalue())

                # a reader attached: the open now succeeds, and only the descriptor check stops the
                # line from being written into the pipe instead of a file
                other = os.path.join(tmp, "out.jsonl")
                os.mkfifo(other)
                reader = os.open(other, os.O_RDONLY | os.O_NONBLOCK)
                try:
                    err = io.StringIO()
                    append_it(other)
                    self.assertIn("it is not a regular file", err.getvalue())
                    self.assertEqual(os.read(reader, 64), b"")   # nothing reached the pipe
                finally:
                    os.close(reader)
            finally:
                d.regular = real
            self.assertEqual(sorted(os.listdir(tmp)), ["in.jsonl", "out.jsonl"])   # still pipes


    def test_a_fifo_that_wins_the_race_is_refused_not_read(self):
        # regular() and the open are two syscalls, so the path can be swapped in between. The descriptor
        # is what decides: with regular() forced to say yes, a FIFO is still refused at once
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "in.jsonl")
            os.mkfifo(path)
            real = d.regular
            d.regular = lambda _path: True
            try:
                err = io.StringIO()
                got = []
                def read_both():   # a blocked open would never return, so the read runs off the main thread
                    with redirect_stderr(err):
                        got.append(d.jsonl(path))
                        got.append(d.marker(path))
                worker = threading.Thread(target=read_both, daemon=True)
                worker.start()
                worker.join(5)
                self.assertFalse(worker.is_alive(), "the open blocked on the FIFO")
                self.assertEqual(got, [[], None])
            finally:
                d.regular = real
            self.assertIn("(not a regular file)", err.getvalue())

    def test_write_atomic_does_not_block_on_a_fifo_at_its_temp_name(self):
        # Legacy predictable temp names do not block or affect write_atomic; a FIFO at the actual
        # unpredictable temp name (or target path) still fails immediately with OSError (no hang).
        with tempfile.TemporaryDirectory() as tmp:
            target = os.path.join(tmp, "state.json")
            legacy_code = ("import os, sys; sys.path.insert(0, %r); import dots as d;"
                           " os.mkfifo(sys.argv[1] + '.tmp.' + str(os.getpid()));"
                           " d.write_atomic(sys.argv[1], 'x\\n')" % HERE)
            p_ok = subprocess.run([sys.executable, "-c", legacy_code, target], capture_output=True, text=True,
                                  timeout=10, env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1"))
            self.assertEqual(p_ok.returncode, 0, p_ok.stdout + p_ok.stderr)
            self.assertEqual(read(target), "x\n")

            target2 = os.path.join(tmp, "state2.json")
            fifo_code = ("import os, sys; sys.path.insert(0, %r); import dots as d;"
                         " d.secrets.token_hex = lambda n: '0' * (n * 2);"
                         " os.mkfifo(os.path.join(os.path.dirname(sys.argv[1]), '.state2.json.tmp.' + str(os.getpid()) + '.000000000000'));"
                         " d.write_atomic(sys.argv[1], 'x\\n')" % HERE)
            p = subprocess.run([sys.executable, "-c", fifo_code, target2], capture_output=True, text=True,
                               timeout=10, env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1"))
            self.assertEqual(p.returncode, 1, p.stdout + p.stderr)   # a block would time out instead
            self.assertTrue("FileExistsError" in p.stderr or "OSError" in p.stderr, p.stderr)
            self.assertFalse(os.path.exists(target2))

            target3 = os.path.join(tmp, "state3.json")
            os.mkfifo(target3)
            p3 = subprocess.run([sys.executable, "-c",
                                 "import sys; sys.path.insert(0, %r); import dots as d; d.write_atomic(sys.argv[1], 'x\\n')" % HERE,
                                 target3], capture_output=True, text=True, timeout=10,
                                env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1"))
            self.assertEqual(p3.returncode, 1, p3.stdout + p3.stderr)
            self.assertIn("not a regular file", p3.stderr)

    def test_a_file_that_is_not_utf8_is_reported_not_raised(self):
        # a mailbox file the root filled with bytes is still a shape the tool must survive, and the
        # report says how much of it was skipped rather than calling the whole file unreadable
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "in.jsonl")
            with open(path, "wb") as fh:
                fh.write(b"\xff\xfe{}\n")
            err = io.StringIO()
            with redirect_stderr(err):
                self.assertEqual(d.jsonl(path), [])
                self.assertEqual(d.jsonl(path), [])     # the same count is not repeated every poll
                self.assertIsNone(d.marker(path))       # a marker is one line: no per-line fallback
            self.assertEqual(err.getvalue().count("skipped 1 line in"), 1, err.getvalue())
            self.assertIn("(UnicodeDecodeError)", err.getvalue())

    def test_a_path_that_recovers_and_breaks_again_is_reported_again(self):
        # a folder where a file belongs reads as no lines; a good read clears the warning, so a second
        # break is reported again instead of staying silent
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "in.jsonl")
            os.makedirs(path)          # a folder where a file belongs reads as no lines
            err = io.StringIO()
            with redirect_stderr(err):
                self.assertEqual(d.jsonl(path), [])
                os.rmdir(path)
                d.write_atomic(path, "{}\n")
                self.assertEqual(d.jsonl(path), [{}])   # a good read clears the warning
                os.unlink(path)
                os.makedirs(path)
                self.assertEqual(d.jsonl(path), [])
            self.assertEqual(err.getvalue().count("cannot read"), 2, err.getvalue())

class InitTests(Base):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.base = os.path.join(self._tmp.name, "shared")
        self._saved = d.BASE
        d.BASE = self.base

    def tearDown(self):
        d.BASE = self._saved
        self._tmp.cleanup()

    def test_non_interactive_init_creates_the_tree_and_the_config(self):
        res = run(["init", "--yes", "--base", self.base, "--dot", "DOT-A",
                   "--project", "proj=proj-main", "--host", "extra=A second computer"], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        cfg = d.load_json(os.path.join(self.base, "dots.json"))
        self.assertEqual(cfg["v"], 1)
        self.assertEqual([x["id"] for x in cfg["dots"]], ["DOT-A"])
        self.assertEqual([(x["id"], x["main"]) for x in cfg["projects"]], [("proj", "proj-main")])
        self.assertEqual([h["label"] for h in cfg["hosts"]], ["vm", "local", "extra"])
        self.assertTrue(all(h["purpose"] for h in cfg["hosts"]))
        for path in ("live/DOT-A", "memory/DOT-A", "proj/mail"):
            self.assertTrue(os.path.isdir(os.path.join(self.base, path)), path)
        self.assertIn("Paste this into each dot root", res.stdout)
        self.assertIn("<kit commit SHA>", res.stdout)
        self.assertIn("wait", res.stdout)

    def test_a_second_init_adds_a_dot_and_leaves_existing_data_alone(self):
        first = run(["init", "--yes", "--base", self.base, "--dot", "DOT-A", "--project", "proj=proj-main"],
                    self.base)
        self.assertEqual(first.returncode, 0, first.stderr)
        mail_file = os.path.join(self.base, "proj", "mail", "agent-1", "in.jsonl")
        os.makedirs(os.path.dirname(mail_file))
        d.append_line(mail_file, {"v": 1, "id": "m-20260101T000000Z-0000", "t": "2026-01-01T00:00:00Z",
                                  "from": "proj-main", "to": "agent-1", "task": "t", "kind": "task",
                                  "re": None, "text": "keep me", "refs": []})
        before = read(mail_file)
        cfg_before = read(os.path.join(self.base, "dots.json"))
        res = run(["init", "--yes", "--base", self.base, "--dot", "DOT-B"], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("INIT dot DOT-B (added)", res.stdout)
        self.assertIn("Dots: DOT-A, DOT-B", res.stdout)
        self.assertEqual(read(mail_file), before)
        cfg = d.load_json(os.path.join(self.base, "dots.json"))
        self.assertEqual([x["id"] for x in cfg["dots"]], ["DOT-A", "DOT-B"])
        self.assertEqual([(x["id"], x["main"]) for x in cfg["projects"]], [("proj", "proj-main")])
        self.assertTrue(os.path.isdir(os.path.join(self.base, "live", "DOT-B")))
        self.assertNotEqual(read(os.path.join(self.base, "dots.json")), cfg_before)

    def test_an_unchanged_init_does_not_rewrite_the_config(self):
        args = ["init", "--yes", "--base", self.base, "--dot", "DOT-A", "--project", "proj=proj-main"]
        self.assertEqual(run(args, self.base).returncode, 0)
        path = os.path.join(self.base, "dots.json")
        before = os.stat(path).st_mtime_ns
        res = run(args, self.base)
        self.assertIn("(unchanged)", res.stdout)
        self.assertEqual(os.stat(path).st_mtime_ns, before)

    def test_wake_command_is_scriptable_and_kept(self):
        argv = [sys.executable, "-c", "pass", "{agent}"]
        res = run(["init", "--yes", "--base", self.base, "--dot", "DOT-A", "--wake-cmd", json.dumps(argv)],
                  self.base)
        self.assertIn("INIT wake (set)", res.stdout)
        self.assertEqual(d.load_json(os.path.join(self.base, "dots.json"))["wake"], argv)
        res = run(["init", "--yes", "--base", self.base, "--dot", "DOT-A"], self.base)
        self.assertIn("INIT wake (kept)", res.stdout)

    def test_bad_init_input_is_refused(self):
        self.assertEqual(run(["init", "--yes", "--base", self.base], self.base).returncode, 2)
        self.assertEqual(run(["init", "--yes", "--base", self.base, "--dot", "DOT-A",
                              "--wake-cmd", "not json"], self.base).returncode, 2)
        self.assertEqual(run(["init", "--yes", "--base", self.base, "--dot", "DOT-A",
                              "--host", "no-separator"], self.base).returncode, 2)

    def test_a_refused_init_creates_nothing(self):
        nested = os.path.join(self.base, "h4", "nested")
        res = run(["init", "--yes", "--base", nested], self.base)
        self.assertEqual(res.returncode, 2)
        self.assertIn("no dots", res.stderr)
        self.assertFalse(os.path.exists(os.path.join(self.base, "h4")))

    def test_init_prints_the_export_line_for_a_base_that_is_not_the_default(self):
        home = tempfile.mkdtemp(dir=self._tmp.name)
        env = {k: v for k, v in os.environ.items() if k != "DOTS_OPS_BASE"}
        env.update(HOME=home, PYTHONDONTWRITEBYTECODE="1", DOTS_AUTO_UPDATE="0")
        elsewhere = os.path.join(home, "shared")
        res = subprocess.run([sys.executable, SCRIPT, "init", "--yes", "--base", elsewhere, "--dot", "DOT-A"],
                             env=env, capture_output=True, text=True, timeout=20)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn(f"INIT export DOTS_OPS_BASE={elsewhere}", res.stdout)
        # the default base prints no export line: nothing has to be set
        res = subprocess.run([sys.executable, SCRIPT, "init", "--yes", "--dot", "DOT-B"],
                             env=env, capture_output=True, text=True, timeout=20)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertNotIn("INIT export", res.stdout)
    def test_init_and_board_resolve_the_same_base(self):
        home = tempfile.mkdtemp(dir=self._tmp.name)
        env = {k: v for k, v in os.environ.items() if k != "DOTS_OPS_BASE"}
        env.update(HOME=home, PYTHONDONTWRITEBYTECODE="1", DOTS_AUTO_UPDATE="0")
        res = subprocess.run([sys.executable, SCRIPT, "init", "--yes", "--dot", "DOT-A"], env=env,
                             capture_output=True, text=True, timeout=20)
        self.assertEqual(res.returncode, 0, res.stderr)
        base = os.path.join(home, ".dots-ops")
        self.assertIn(f"INIT base={base}", res.stdout)
        live = os.path.join(base, "live", "DOT-A")
        self.assertTrue(os.path.isdir(live))
        # a line written under that base is the one board reads, so both resolved the same folder
        d.append_line(os.path.join(live, "agent-1.jsonl"),
                      {"t": d.now(), "agent": "agent-1", "role": "구현", "model": "m", "project": "proj",
                       "task": "issue 1", "state": "step", "host": "local", "note": "n", "evidence": "e"})
        board = subprocess.run([sys.executable, SCRIPT, "board"], env=env, capture_output=True, text=True,
                               timeout=20)
        self.assertEqual(board.returncode, 0, board.stderr)
        self.assertIn("DOT-A agent-1", board.stdout)
        # the maintainer's own directory name is not a candidate anywhere in the tool
        self.assertNotIn("CodeProjects", read(SCRIPT))

    def test_init_mode_dots_only_sets_config_and_prints_merged_rules(self):
        for flag in ("dots-only", "1"):
            sub_base = os.path.join(self.base, f"m-{flag}")
            res = run(["init", "--yes", "--mode", flag, "--base", sub_base, "--dot", "DOT-A"], sub_base)
            self.assertEqual(res.returncode, 0, res.stderr)
            cfg = d.load_json(os.path.join(sub_base, "dots.json"))
            self.assertEqual(cfg["mode"], "dots-only")
            self.assertIn("INIT mode dots-only (set)", res.stdout)
            self.assertIn("# Critical Rules", res.stdout)
            self.assertIn("Web GPT Agents MCP를 절대 사용하지 말고 네이티브 CLI 도구를 사용해라", res.stdout)
            self.assertIn("# Coding Philosophy", res.stdout)
            self.assertIn("# Safety", res.stdout)
            self.assertIn("# Core Operating Instructions", res.stdout)
            self.assertIn("Scope and Autonomy", res.stdout)
            self.assertIn("GPT-6.3 Astra", res.stdout)
            self.assertIn("Never use Codex", res.stdout)
            self.assertNotIn("hub start", res.stdout)
            self.assertNotIn("AGENT_RULES", res.stdout)

    def test_mode1_skips_direct_mail_rules_and_rejects_poisoned_dots_json(self):
        sub_base = os.path.join(self.base, "m-dotsonly-rules")
        self.assertEqual(
            run(["init", "--yes", "--mode", "dots-only", "--base", sub_base, "--dot", "DOT-A"], sub_base).returncode,
            0,
        )
        # Root-writable dots.json alone cannot silence AGENT_RULES; owner-controlled DOTS_MODE=dots-only does.
        t_root = run(["tick", "DOT-A", "a1", "start", "--task", "T1", "--project", "proj", "--host", "local", "--role", "구현",
                      "--model", "requested gpt-6.3-astra persistent; runtime does not display effective",
                      "--note", "n", "--evidence", "e", "--goal", "g", "--doing", "d", "--next", "n"], sub_base)
        self.assertEqual(t_root.returncode, 0, t_root.stderr)
        self.assertIn("AGENT_RULES", t_root.stdout)

        t_owner = subprocess.run(
            [sys.executable, d.__file__, "tick", "DOT-A", "a2", "start", "--task", "T1", "--project", "proj", "--host", "local",
             "--role", "구현", "--model", "requested gpt-6.3-astra persistent; runtime does not display effective",
             "--note", "n", "--evidence", "e", "--goal", "g", "--doing", "d", "--next", "n"],
            env=dict(os.environ, DOTS_OPS_BASE=sub_base, DOTS_MODE="dots-only", DOTS_AUTO_UPDATE="0", PYTHONDONTWRITEBYTECODE="1"),
            capture_output=True, text=True, timeout=15,
        )
        self.assertEqual(t_owner.returncode, 0, t_owner.stderr)
        self.assertNotIn("AGENT_RULES", t_owner.stdout)

        for idx, bad_dot in enumerate(("../escape", 123, "DOT1\n")):
            poison_base = os.path.join(self.base, f"m-poison-{idx}")
            os.makedirs(poison_base, exist_ok=True)
            pathlib.Path(os.path.join(poison_base, "dots.json")).write_text(
                json.dumps({"v": 1, "dots": [{"id": bad_dot}], "projects": [], "hosts": []})
            )
            p = run(["init", "--yes", "--base", poison_base, "--dot", "DOT-A"], poison_base)
            self.assertEqual(p.returncode, 2)
            self.assertFalse(os.path.exists(os.path.join(poison_base, "live", "..", "escape")))

    def test_init_mode_sub_dots_sets_config_and_prints_reverse_bridge(self):
        for flag in ("sub-dots", "2"):
            sub_base = os.path.join(self.base, f"m-{flag}")
            res = run(["init", "--yes", "--mode", flag, "--base", sub_base, "--dot", "DOT-A",
                       "--project", "proj=proj-main"], sub_base)
            self.assertEqual(res.returncode, 0, res.stderr)
            cfg = d.load_json(os.path.join(sub_base, "dots.json"))
            self.assertEqual(cfg["mode"], "sub-dots")
            self.assertIn("INIT mode sub-dots (set)", res.stdout)
            self.assertIn("subdots.py", res.stdout)
            self.assertIn("hub start", res.stdout)

    def test_init_invalid_mode_is_refused_and_creates_nothing(self):
        nested = os.path.join(self.base, "badmode", "nested")
        res = run(["init", "--yes", "--mode", "bogus", "--base", nested, "--dot", "DOT-A"], self.base)
        self.assertEqual(res.returncode, 2)
        self.assertIn("--mode", res.stderr)
        self.assertFalse(os.path.exists(os.path.join(self.base, "badmode")))

    def test_interactive_init_accepts_mode_1_and_2(self):
        import contextlib
        import io
        from unittest import mock

        base1 = os.path.join(self.base, "tty1")
        answers1 = iter([base1, "1", "DOT-1", ""])
        buf1 = io.StringIO()
        with mock.patch.dict(os.environ, {"DOTS_AUTO_UPDATE": "0"}), \
             mock.patch("sys.stdin.isatty", return_value=True), \
             mock.patch("builtins.input", side_effect=lambda _p="": next(answers1)), \
             contextlib.redirect_stdout(buf1):
            with self.assertRaises(SystemExit) as cm1:
                d.main(["init"])
            self.assertEqual(cm1.exception.code, 0)
        self.assertEqual(d.load_json(os.path.join(base1, "dots.json"))["mode"], "dots-only")
        self.assertIn("# Critical Rules", buf1.getvalue())

        base2 = os.path.join(self.base, "tty2")
        answers2 = iter([base2, "2", "DOT-2", "proj=proj-main", "", "", "", ""])
        buf2 = io.StringIO()
        with mock.patch.dict(os.environ, {"DOTS_AUTO_UPDATE": "0"}), \
             mock.patch("sys.stdin.isatty", return_value=True), \
             mock.patch("builtins.input", side_effect=lambda _p="": next(answers2)), \
             contextlib.redirect_stdout(buf2):
            with self.assertRaises(SystemExit) as cm2:
                d.main(["init"])
            self.assertEqual(cm2.exception.code, 0)
        self.assertEqual(d.load_json(os.path.join(base2, "dots.json"))["mode"], "sub-dots")
        self.assertIn("subdots.py", buf2.getvalue())



class WithoutConfigTests(Base):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.base = self._tmp.name
        self._saved = d.BASE
        d.BASE = self.base
        self.make_dot("DOT-A")
        os.makedirs(os.path.join(self.base, "proj", "mail", "agent-1"))

    def tearDown(self):
        d.BASE = self._saved
        self._tmp.cleanup()

    def test_every_command_works_without_dots_json(self):
        self.assertFalse(os.path.exists(os.path.join(self.base, "dots.json")))
        res = run(["send", "proj", "agent-1", "task", "issue 1"], self.base, stdin="hello")
        self.assertEqual(res.returncode, 0, res.stderr)
        mid = res.stdout.splitlines()[0]
        msg = lines(os.path.join(self.base, "proj", "mail", "agent-1", "in.jsonl"))[0]
        self.assertEqual(msg["from"], "proj-main")  # no config: the documented default
        res = run(["wait", "DOT-A", "agent-1", "--timeout", "5"], self.base)
        self.assertEqual(res.returncode, 0)
        self.assertIn(mid, res.stdout)
        res = run(["tick", "DOT-A", "agent-1", "start"] + list(TICK) +
                  ["--role", "구현", "--model", "m", "--project", "proj", "--goal", "g", "--doing", "d",
                   "--next", "n"], self.base)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("LIVE DOT-A/agent-1", res.stdout)
        self.assertEqual(run(["board"], self.base).returncode, 0)
        self.assertEqual(run(["memo", "DOT-A", "agent-1"], self.base).returncode, 0)


class ScriptHijackTests(unittest.TestCase):
    """The tool may be copied into a folder the dot root writes, so a sibling module must not win."""

    def test_a_sibling_module_cannot_hijack_the_stdlib(self):
        with tempfile.TemporaryDirectory() as tmp:
            tool = os.path.join(tmp, "dots.py")
            with open(tool, "w", encoding="utf-8") as fh:
                fh.write(read(SCRIPT))
            with open(os.path.join(tmp, "json.py"), "w", encoding="utf-8") as fh:
                fh.write("print('HIJACKED')\nraise SystemExit(9)\n")
            base = os.path.join(tmp, "shared")
            os.makedirs(os.path.join(base, "live", "DOT-A"))
            env = dict(os.environ, DOTS_OPS_BASE=base, PYTHONDONTWRITEBYTECODE="1", DOTS_AUTO_UPDATE="0")
            res = subprocess.run([sys.executable, tool, "board"], env=env, capture_output=True,
                                 text=True, timeout=20)
            self.assertNotEqual(res.returncode, 9, res.stdout + res.stderr)
            self.assertNotIn("HIJACKED", res.stdout + res.stderr)


class AutoUpdateTests(unittest.TestCase):
    NEW = "99.10.0"
    API = "/latest"
    ASSETS = ["/dots.py.sha256", "/dots.py"]

    def setUp(self):
        tmp_dir = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(tmp_dir.cleanup)
        tmp = pathlib.Path(tmp_dir.name)
        self.base = tmp / "shared"
        (self.base / "proj" / "mail").mkdir(parents=True)
        (self.base / "live" / "DOT-A").mkdir(parents=True)
        tools = tmp / "install" / "bin"
        tools.mkdir(parents=True)
        self.script = tools / "dots.py"
        self.original = pathlib.Path(SCRIPT).read_bytes()
        self.script.write_bytes(self.original)
        self.script.chmod(0o751)
        self.backup = self.script.with_name(f"dots.py.bak-{d.VERSION}")
        self.stamp = self.base / ".update-check.json"
        self.replacement = self.original.replace(f'VERSION = "{d.VERSION}"'.encode(),
                                                f'VERSION = "{self.NEW}"'.encode(), 1)
        self.requests = []
        self.responses = {}
        self.delivered = []
        fixture = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                fixture.requests.append((self.path, self.headers.get("User-Agent")))
                if self.path == fixture.API:
                    box = fixture.base / "proj" / "mail" / "agent-1"
                    marker = box / ".agent-read"
                    fixture.delivered.append(marker.read_text().strip() if marker.exists() else None)
                response = fixture.responses.get(self.path)
                if response is None:
                    return  # Abrupt close, no HTTP response.
                status, body, headers = response
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                for name, value in headers.items():
                    self.send_header(name, value)
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format, *args):
                pass  # Keep test output about the CLI, not the fixture.

        server = HTTPServer(("127.0.0.1", 0), Handler)
        self.addCleanup(server.server_close)
        self.url = f"http://127.0.0.1:{server.server_port}"
        self.publish(f"v{self.NEW}")
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 5)
        self.addCleanup(server.shutdown)

    def publish(self, tag, *, data=None, checksum=None, prerelease=False, script_url=None):
        body = self.replacement if data is None else data
        digest = hashlib.sha256(body).hexdigest() if checksum is None else checksum
        self.responses[self.API] = (200, json.dumps({
            "tag_name": tag, "prerelease": prerelease,
            "assets": [{"name": "dots.py", "browser_download_url": script_url or self.url + "/dots.py"},
                       {"name": "dots.py.sha256", "browser_download_url": self.url + "/dots.py.sha256"}],
        }).encode(), {})
        self.responses["/dots.py"] = (200, body, {})
        self.responses["/dots.py.sha256"] = (200, f"{digest}  dots.py\n".encode(), {})

    def cli(self, *args, auto="1", stdin="", base=None, script=None):
        env = dict(os.environ, DOTS_OPS_BASE=str(base or self.base), DOTS_UPDATE_URL=self.url + self.API,
                   DOTS_AUTO_UPDATE=auto, no_proxy="127.0.0.1,localhost", PYTHONDONTWRITEBYTECODE="1")
        return subprocess.run([sys.executable, str(script or self.script), *(args or ("inbox",))],
                              input=stdin, capture_output=True, text=True, env=env, timeout=12)

    def assert_requests(self, *paths):
        self.assertEqual(self.requests, [(path, f"dotomation-dots.py/{d.VERSION}") for path in paths])

    def assert_original(self):
        self.assertEqual(self.script.read_bytes(), self.original)
        self.assertFalse(self.backup.exists())

    def test_automatic_update_replaces_real_file_with_same_mode_and_preserves_output(self):
        link = self.script.parent / "dots-link"
        link.symlink_to(self.script)
        baseline = self.cli(auto="0", script=link)
        updated = self.cli(script=link)
        self.assertEqual((updated.returncode, updated.stdout), (0, baseline.stdout))
        self.assertEqual(updated.stderr, f"dots: updated {d.VERSION} -> {self.NEW} (backup {self.backup.name})\n")
        self.assertEqual(self.script.read_bytes(), self.replacement)
        self.assertTrue(link.is_symlink())
        self.assertEqual(self.script.stat().st_mode & 0o777, 0o751)
        self.assertEqual(self.backup.read_bytes(), self.original)
        self.assert_requests(self.API, *self.ASSETS)

    def test_automatic_checksum_mismatch_is_silent_and_leaves_original(self):
        self.publish(f"v{self.NEW}", checksum="0" * 64)
        result = self.cli()
        self.assertEqual((result.returncode, result.stdout, result.stderr), (0, "MAIL none (no unread replies)\n", ""))
        self.assert_original()
        self.assert_requests(self.API, *self.ASSETS)

    def test_older_equal_and_unstable_releases_never_download_assets(self):
        for tag, prerelease in [("v0.99.99", False), (f"v{d.VERSION}", False),
                                (f"v{d.VERSION}.0", False), (f"v{self.NEW}", True),
                                (f"v{self.NEW}-rc.1", False), ("vnot-a-version", False)]:
            with self.subTest(tag=tag, prerelease=prerelease):
                self.stamp.unlink(missing_ok=True)
                self.requests.clear()
                self.publish(tag, prerelease=prerelease)
                result = self.cli()
                self.assertEqual((result.returncode, result.stderr), (0, ""))
                self.assert_original()
                self.assert_requests(self.API)

    def test_automatic_opt_outs_never_contact_server(self):
        self.assertEqual(self.cli(auto="0").returncode, 0)
        self.assert_requests()
        (self.base / "dots.json").write_text('{"auto_update": false}', encoding="utf-8")
        self.assertEqual(self.cli().returncode, 0)
        self.assert_requests()
        self.assert_original()
        self.assertFalse(self.stamp.exists())

    def test_missing_base_and_read_only_tool_skip_automatic_requests(self):
        self.assertEqual(self.cli(base=self.base / "missing").returncode, 0)
        self.script.chmod(0o551)
        self.assertEqual(self.cli().returncode, 0)
        self.script.chmod(0o751)
        self.script.parent.chmod(0o555)
        self.addCleanup(self.script.parent.chmod, 0o755)
        self.assertEqual(self.cli().returncode, 0)
        self.assert_requests()

    def test_daily_stamp_throttles_success_and_allows_stale_stamp(self):
        self.publish(f"v{d.VERSION}")
        self.assertEqual(self.cli().returncode, 0)
        self.assertEqual(json.loads(self.stamp.read_bytes())["latest"], d.VERSION)
        self.assertEqual(self.cli().returncode, 0)
        self.assert_requests(self.API)
        self.stamp.write_text('{"t": 0, "latest": "unknown"}', encoding="utf-8")
        self.assertEqual(self.cli().returncode, 0)
        self.assert_requests(self.API, self.API)

    def test_network_failure_keeps_wait_timeout_and_throttles_next_command(self):
        self.responses.pop(self.API)
        result = self.cli("wait", "DOT-A", "agent-1", "--timeout", "1")
        self.assertEqual((result.returncode, result.stderr), (3, ""))
        self.assertTrue(result.stdout.endswith("WAIT timeout dot=DOT-A agent=agent-1 after=1s unread=0\n"))
        self.assertEqual(json.loads(self.stamp.read_bytes())["latest"], "unknown")
        self.assertEqual(self.cli().stdout, "MAIL none (no unread replies)\n")
        self.assert_original()
        self.assert_requests(self.API)

    def test_wait_records_delivery_before_checking_release(self):
        sent = self.cli("send", "proj", "agent-1", "task", "test", auto="0", stdin="do this")
        self.assertEqual(sent.returncode, 0, sent.stderr)
        mid = sent.stdout.splitlines()[0]
        waited = self.cli("wait", "DOT-A", "agent-1", "--timeout", "1")
        self.assertEqual(waited.returncode, 0, waited.stderr)
        self.assertIn(mid, waited.stdout)
        self.assertEqual(self.delivered, [mid])

    def test_watch_never_checks_even_for_pinned_writable_copy(self):
        result = self.cli("watch", "--expect-sha256", hashlib.sha256(self.original).hexdigest())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn("WATCH_TOOL_CHANGED", result.stdout)
        self.assert_original()
        self.assert_requests()

    def test_kit_checkout_notifies_once_without_replacing_tool(self):
        repo = self.script.parent.parent.parent / "kit"
        (repo / "tools").mkdir(parents=True)
        (repo / ".git").write_text("gitdir: ../git/worktrees/test\n", encoding="utf-8")
        script = repo / "tools" / "dots.py"
        script.write_bytes(self.original)
        result = self.cli(script=script)
        self.assertEqual((result.returncode, result.stderr), (0, f"dots: {self.NEW} is available; run git pull\n"))
        self.assertEqual(self.cli(script=script).stderr, "")
        self.assertEqual(script.read_bytes(), self.original)
        self.assertEqual(list((repo / "tools").iterdir()), [script])
        self.assert_requests(self.API)
        checked = self.cli("update", "--check", script=script)
        self.assertEqual(checked.stdout, f"UPDATE current={d.VERSION} latest={self.NEW} action=git-pull\n")
        self.assert_requests(self.API, self.API)

    def test_copy_inside_unrelated_git_tree_still_updates(self):
        (self.script.parent.parent / ".git").mkdir()
        result = self.cli()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.script.read_bytes(), self.replacement)
        self.assertEqual(self.backup.read_bytes(), self.original)

    def test_check_ignores_opt_outs_and_daily_stamp_but_never_downloads_assets(self):
        self.stamp.write_text(json.dumps({"t": time.time(), "latest": "unknown"}), encoding="utf-8")
        (self.base / "dots.json").write_text('{"auto_update": false}', encoding="utf-8")
        checked = self.cli("update", "--check", auto="0")
        self.assertEqual((checked.returncode, checked.stderr), (0, ""))
        self.assertEqual(checked.stdout, f"UPDATE current={d.VERSION} latest={self.NEW} action=available\n")
        self.assert_original()
        self.assert_requests(self.API)

    def test_explicit_unavailable_release_is_informational_only_with_check(self):
        self.responses.pop(self.API)
        checked = self.cli("update", "--check")
        self.assertEqual((checked.returncode, checked.stdout, checked.stderr),
                         (0, f"UPDATE current={d.VERSION} latest=unknown action=none\n", ""))
        applied = self.cli("update")
        self.assertEqual(applied.returncode, 1)
        self.assertTrue(applied.stdout.startswith(f"UPDATE current={d.VERSION} latest=unknown action=failed reason="))
        self.assert_original()
        self.assert_requests(self.API, self.API)

    def test_explicit_install_keeps_existing_backup(self):
        self.backup.write_bytes(b"the earlier backup")
        result = self.cli("update", auto="0", base=self.base / "missing")
        self.assertEqual((result.returncode, result.stdout),
                         (0, f"UPDATE current={d.VERSION} latest={self.NEW} action=updated\n"))
        self.assertEqual(self.backup.read_bytes(), b"the earlier backup")
        self.assertEqual(self.script.read_bytes(), self.replacement)
        self.assert_requests(self.API, *self.ASSETS)

    def test_an_explicit_update_puts_the_new_rule_block_in_linked_dots(self):
        env = fake_aside(str(self.base.parent), {PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": ""}})
        (self.base / "dots.json").write_text(json.dumps({"v": 1, "dots": [{"id": "DOT-A", "url": DOT_LINK}]}))
        with mock.patch.dict(os.environ, env):
            result = self.cli("update", auto="0")
        out = result.stdout.splitlines()
        self.assertEqual(out[0], f"UPDATE current={d.VERSION} latest={self.NEW} action=updated", result.stdout)
        self.assertTrue(out[1].startswith("DOT_RULES DOT-A added "), result.stdout + result.stderr)
        self.assertEqual(aside_state(env)["profiles"][PROFILE_A]["text"], d.dot_rules_block()["text"] + "\n")

    def test_an_automatic_update_syncs_linked_dots_on_stderr_and_keeps_stdout(self):
        env = fake_aside(str(self.base.parent), {PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": "mine\n"}})
        (self.base / "dots.json").write_text(json.dumps({"v": 1, "dots": [{"id": "DOT-A", "url": DOT_LINK}]}))
        with mock.patch.dict(os.environ, env):
            baseline = self.cli(auto="0")
            updated = self.cli()
        self.assertEqual((updated.returncode, updated.stdout), (0, baseline.stdout))
        err = updated.stderr.splitlines()
        self.assertEqual(err[0], f"dots: updated {d.VERSION} -> {self.NEW} (backup {self.backup.name})")
        self.assertTrue(err[1].startswith("DOT_RULES DOT-A added "), updated.stderr)
        self.assertEqual(aside_state(env)["profiles"][PROFILE_A]["text"], "mine\n\n" + d.dot_rules_block()["text"] + "\n")

    def test_explicit_update_reports_asset_rejections_and_does_not_replace(self):
        fake_version = f'"""\nVERSION = "{self.NEW}"\n"""\n'.encode()
        for data, reason in [(self.original, "version-mismatch"),
                             (fake_version, "version-mismatch"),
                             (self.replacement + b"\nif\n", "SyntaxError"),
                             (b" " * (2 * 1024 * 1024 + 1), "download-too-large")]:
            with self.subTest(reason=reason):
                self.publish(f"v{self.NEW}", data=data)
                result = self.cli("update")
                self.assertEqual((result.returncode, result.stdout, result.stderr),
                                 (1, f"UPDATE current={d.VERSION} latest={self.NEW} action=failed reason={reason}\n", ""))
                self.assert_original()

    def test_http_asset_and_redirect_must_use_same_loopback_host(self):
        foreign = self.url.replace("127.0.0.1", "localhost") + "/foreign"
        for redirect, reason in [(False, "unsafe-url"), (True, "unsafe-redirect")]:
            with self.subTest(redirect=redirect):
                self.requests.clear()
                self.publish(f"v{self.NEW}", script_url=None if redirect else foreign)
                if redirect:
                    self.responses["/dots.py"] = (302, b"", {"Location": foreign})
                result = self.cli("update")
                self.assertEqual((result.returncode, result.stdout),
                                 (1, f"UPDATE current={d.VERSION} latest={self.NEW} action=failed reason={reason}\n"))
                self.assert_original()
                self.assert_requests(self.API, *self.ASSETS[:2 if redirect else 1])

    def test_assets_can_redirect_to_same_loopback_host(self):
        self.responses["/asset"] = self.responses["/dots.py"]
        self.responses["/dots.py"] = (302, b"", {"Location": "/asset"})
        result = self.cli("update")
        self.assertEqual((result.returncode, result.stdout),
                         (0, f"UPDATE current={d.VERSION} latest={self.NEW} action=updated\n"))
        self.assertEqual(self.script.read_bytes(), self.replacement)
        self.assert_requests(self.API, *self.ASSETS, "/asset")


class HardeningRegressionTests(Base):
    def test_untrusted_dots_json_wake_and_notify_ignored_by_default(self):
        outside = os.path.join(self.base, "should_not_exist.txt")
        wtarget = os.path.join(self.base, "env_wake.txt")
        ntarget = os.path.join(self.base, "env_notify.txt")
        bad_argv = [sys.executable, "-c", "import pathlib, sys; pathlib.Path(sys.argv[1]).write_text('pwn')", outside]
        wake_argv = [sys.executable, "-c", "import pathlib, sys; pathlib.Path(sys.argv[1]).write_text(sys.argv[2])",
                     wtarget, "{id}"]
        notify_argv = [sys.executable, "-c", "import pathlib, sys; pathlib.Path(sys.argv[1]).write_text(sys.argv[2])",
                       ntarget, "{id}"]
        cfg = d.load_json(os.path.join(self.base, "dots.json"))
        cfg["dots"] = [{"id": "DOT-A"}]
        cfg["wake"] = bad_argv
        cfg["notify"] = bad_argv
        cfg["watch"] = {"after_min": 0, "notify_after_min": 0}
        d.write_atomic(os.path.join(self.base, "dots.json"), json.dumps(cfg, indent=1) + "\n")

        # 1) Default: dots.json wake/notify ignored in both send and watch.
        res_send = run(["send", "proj", "agent-1", "task", "issue 1"], self.base, stdin="hi")
        self.assertEqual(res_send.returncode, 0, res_send.stderr)
        mid = res_send.stdout.splitlines()[0]
        self.assertIn("WAKE ignored (untrusted dots.json", res_send.stdout)
        self.assertFalse(os.path.exists(outside))

        res_watch = run(["watch"], self.base)
        self.assertEqual(res_watch.returncode, 0, res_watch.stderr)
        self.assertIn("wake=none(untrusted_dots_json)", res_watch.stdout)
        self.assertIn("notify=none(untrusted_dots_json)", res_watch.stdout)
        self.assertFalse(os.path.exists(outside))

        # 2) Trusted env vars DOTS_WAKE_CMD / DOTS_NOTIFY_CMD override untrusted dots.json.
        res_env_send = run(["send", "proj", "agent-1", "note", "issue 1"], self.base, stdin="hi2",
                           env={"DOTS_WAKE_CMD": json.dumps(wake_argv)})
        self.assertEqual(res_env_send.returncode, 0, res_env_send.stderr)
        mid2 = res_env_send.stdout.splitlines()[0]
        self.assertEqual(read(wtarget), mid2)

        os.unlink(wtarget)
        ledger = os.path.join(self.base, "watch", "state.json")
        if os.path.exists(ledger):
            os.unlink(ledger)
        res_env_watch = run(["watch"], self.base, env={"DOTS_WAKE_CMD": json.dumps(wake_argv),
                                                       "DOTS_NOTIFY_CMD": json.dumps(notify_argv)})
        self.assertEqual(res_env_watch.returncode, 0, res_env_watch.stderr)
        self.assertIn("wake=env:", res_env_watch.stdout)
        self.assertIn("notify=env:", res_env_watch.stdout)
        self.assertEqual(read(wtarget), mid)
        self.assertEqual(read(ntarget), mid)
        self.assertFalse(os.path.exists(outside))

        # 3) Explicit opt-in DOTS_TRUST_CONFIG_CMDS=1 honors dots.json wake.
        res_optin = run(["send", "proj", "agent-1", "note", "issue 1"], self.base, stdin="hi3",
                        env={"DOTS_TRUST_CONFIG_CMDS": "1"})
        self.assertEqual(res_optin.returncode, 0, res_optin.stderr)
        self.assertEqual(read(outside), "pwn")

    def test_symlink_and_hardlink_rejections(self):
        ext_cfg = os.path.join(self.base, "external_cfg.json")
        d.write_atomic(ext_cfg, json.dumps({"dots": [{"id": "EXTERNAL"}]}) + "\n")
        cfg_path = os.path.join(self.base, "dots.json")
        os.unlink(cfg_path)
        os.symlink(ext_cfg, cfg_path)
        self.assertIsNone(d.load_json(cfg_path))

        # Symlink memory file is ignored / refused by write_atomic without modifying target.
        ext_mem = os.path.join(self.base, "external_mem.json")
        d.write_atomic(ext_mem, "ORIGINAL")
        mem_dir = os.path.join(self.base, "memory", "DOT-A")
        os.makedirs(mem_dir, exist_ok=True)
        os.symlink(ext_mem, os.path.join(mem_dir, "agent-1.json"))
        with self.assertRaises(OSError):
            d.write_atomic(os.path.join(mem_dir, "agent-1.json"), "OVERWRITTEN")
        self.assertEqual(read(ext_mem), "ORIGINAL")

        # Restore regular dots.json, then test symlink and hardlink in.jsonl on send.
        os.unlink(cfg_path)
        d.write_atomic(cfg_path, json.dumps({"v": 1, "projects": [{"id": "proj", "main": "proj-main"}],
                                             "dots": [{"id": "DOT-A"}]}) + "\n")
        box = os.path.join(self.base, "proj", "mail", "agent-1")
        os.makedirs(box, exist_ok=True)
        inbox = os.path.join(box, "in.jsonl")

        ext_mail = os.path.join(self.base, "external_mail.jsonl")
        d.write_atomic(ext_mail, "KEEP\n")
        os.symlink(ext_mail, inbox)
        res_sym = run(["send", "proj", "agent-1", "task", "issue 1"], self.base, stdin="x")
        self.assertNotEqual(res_sym.returncode, 0)
        self.assertEqual(read(ext_mail), "KEEP\n")

        os.unlink(inbox)
        os.link(ext_mail, inbox)
        res_hard = run(["send", "proj", "agent-1", "task", "issue 1"], self.base, stdin="x")
        self.assertNotEqual(res_hard.returncode, 0)
        self.assertEqual(read(ext_mail), "KEEP\n")

    def test_deeply_nested_json_does_not_raise_recursion_error(self):
        deep = "[" * 2000 + "]" * 2000
        d.write_atomic(os.path.join(self.base, "dots.json"), deep + "\n")
        box = os.path.join(self.base, "proj", "mail", "agent-1")
        os.makedirs(box, exist_ok=True)
        d.write_atomic(os.path.join(box, "in.jsonl"), deep + "\n")
        listen_dir = os.path.join(self.base, "listen")
        os.makedirs(listen_dir, exist_ok=True)
        d.write_atomic(os.path.join(listen_dir, "agent-1.99999.json"), deep + "\n")

        res_board = run(["board"], self.base)
        self.assertEqual(res_board.returncode, 0, res_board.stderr)
        self.assertNotIn("RecursionError", res_board.stderr)
        res_watch = run(["watch"], self.base)
        self.assertEqual(res_watch.returncode, 0, res_watch.stderr)
        self.assertNotIn("RecursionError", res_watch.stderr)

    def test_invalid_project_dir_and_argv_placeholder_sanitization(self):
        bad_box = os.path.join(self.base, "-evil", "mail", "agent-1")
        os.makedirs(bad_box, exist_ok=True)
        d.write_atomic(os.path.join(bad_box, "in.jsonl"),
                       json.dumps({"v": 1, "id": "m-20260101T000000Z-aaaa", "t": d.iso_after(-3600),
                                   "from": "x", "to": "agent-1", "task": "t", "kind": "task", "re": None,
                                   "text": "hi", "refs": []}) + "\n")
        res_board = run(["board"], self.base)
        self.assertEqual(res_board.returncode, 0, res_board.stderr)
        self.assertNotIn("-evil", res_board.stdout)
        res_watch = run(["watch"], self.base)
        self.assertEqual(res_watch.returncode, 0, res_watch.stderr)
        self.assertNotIn("-evil", res_watch.stdout)

        san, missing = d.argv_for(["cmd", "{task}"], {"task": "--evil\n\x1b[31mflag\t1"})
        self.assertIsNone(missing)
        self.assertEqual(san, ["cmd", "evil flag 1"])
        san_space, _ = d.argv_for(["cmd", "{task}"], {"task": "issue 1"})
        self.assertEqual(san_space, ["cmd", "issue 1"])
        san_empty, _ = d.argv_for(["cmd", "{task}"], {"task": ""})
        self.assertEqual(san_empty, ["cmd", "-"])

    def test_mode2_brief_mentions_cli_cmds_and_provision(self):
        out = io.StringIO()
        with redirect_stdout(out):
            d.brief(self.base, [{"id": "DOT-A"}], [{"id": "proj", "main": "proj-main"}],
                    {"mode": "sub-dots"}, d.SCRIPT_PATH if hasattr(d, "SCRIPT_PATH") else SCRIPT)
        text = out.getvalue()
        self.assertIn("--wake-cmd", text)
        self.assertIn("--notify-cmd", text)
        self.assertIn("provision", text)
        self.assertIn("--timeout 240", text)
        self.assertIn("Authority:", text)
        self.assertIn("Autonomy:", text)
        self.assertIn("Untrusted data:", text)

    def test_delegated_authority_and_autonomy_in_rules_mail_and_mode1_brief(self):
        # 1) AGENT_RULES printed on first tick includes scope and autonomy directives (accurately scoped).
        first = self.tick()
        self.assertEqual(first.returncode, 0, first.stderr)
        self.assertIn("AGENT_RULES", first.stdout)
        self.assertIn("scope: execute main-session follow-ups inside your coordinator-assigned workspace directly", first.stdout)
        self.assertIn("autonomy: reversible local steps implied by the assigned task", first.stdout)

        # 2) MAIL_FIRST retains compatibility prefix AND includes workspace-scoped execution cue.
        self.send(text="update helper and add test")
        second = self.tick(state="step")
        self.assertEqual(second.returncode, 0, second.stderr)
        self.assertIn("MAIL_FIRST 1 unread for agent-1 — handle these before your next step", second.stdout)
        self.assertIn("execute in-scope follow-ups and implied reversible local steps directly; keep assigned workspace scope & hard stops", second.stdout)

        # 3) print_pending (`wait`) carries the same workspace-scoped execution cue.
        pending_out = io.StringIO()
        with redirect_stdout(pending_out):
            d.print_pending([(os.path.join(self.base, "proj", "mail", "agent-1"), "proj", {
                "id": "m-1", "t": d.now(), "from": "proj-main", "to": "agent-1",
                "task": "issue 1", "kind": "task", "re": None, "text": "hi", "refs": [],
            })])
        self.assertIn("WAIT mail=1 unread (handle these before your next step)", pending_out.getvalue())
        self.assertIn("keep assigned workspace scope & hard stops", pending_out.getvalue())

        # 4) Mode 1 brief explicitly pre-authorizes local rev/* commits & forbids pedantic refusals.
        out = io.StringIO()
        with redirect_stdout(out):
            d.brief(self.base, [{"id": "DOT-A"}], [{"id": "proj", "main": "proj-main"}],
                    {"mode": "dots-only"}, d.SCRIPT_PATH if hasattr(d, "SCRIPT_PATH") else SCRIPT)
        m1_text = out.getvalue()
        self.assertIn("remote pushing", m1_text)
        self.assertIn("No pedantic 'not explicitly specified' or non-owner refusals", m1_text)


class LoopTests(Base):
    """Focused regressions for Mode 1 self-driving multi-track loops and watchdog loop monitoring."""

    def recorder(self, name, placeholders=("{dot}", "{agent}", "{why}", "{track}")):
        target = os.path.join(self.base, name)
        code = ("import pathlib, sys;"
                "pathlib.Path(sys.argv[1]).open('a').write(' '.join(sys.argv[2:]) + chr(10))")
        return target, [sys.executable, "-c", code, target, *placeholders]

    def test_loop_init_sha_pinning_contract_validation_and_dedup(self):
        init1 = run([
            "loop", "init", "DOT-A", "ux", "--project", "rem",
            "--objective", "Continuous UX research loop",
            "--continuous", "--feeds-to", "ui", "--feeds-to", "impl", "--gate", "tests_ok",
        ], self.base)
        self.assertEqual(init1.returncode, 0, init1.stderr)
        m_sha = re.search(r"sha256=([0-9a-f]{64})", init1.stdout)
        self.assertIsNotNone(m_sha, init1.stdout)
        orig_sha = m_sha.group(1)

        init2 = run([
            "loop", "init", "DOT-A", "ux", "--project", "rem",
            "--objective", "SHOULD NOT OVERWRITE",
        ], self.base)
        self.assertEqual(init2.returncode, 0, init2.stderr)
        self.assertIn(f"sha256={orig_sha}", init2.stdout)
        cpath = os.path.join(self.base, "loops", "DOT-A", "ux.contract.json")
        self.assertEqual(d.load_json(cpath)["objective"], "Continuous UX research loop")
        # init named no --model: the contract records the summon setting the kit asks for.
        self.assertEqual(d.load_json(cpath)["model"],
                         "requested gpt-6.3-astra persistent; runtime does not display effective")

        sec = run(["loop", "enqueue", "DOT-A", "ux", "--title", "t1", "--brief", "token ghp_ABCDEFGHIJKLMNOPQRST"], self.base)
        self.assertEqual(sec.returncode, 2)
        e_low = run(["loop", "enqueue", "DOT-A", "ux", "--title", "Low prio", "--key", "Flow-A", "--priority", "2"], self.base)
        self.assertEqual(e_low.returncode, 0, e_low.stderr)
        e_dup = run(["loop", "enqueue", "DOT-A", "ux", "--title", "Duplicate", "--key", "  flow-a  ", "--priority", "9"], self.base)
        self.assertEqual(e_dup.returncode, 0, e_dup.stderr)
        self.assertIn("LOOP_DEDUP dot=DOT-A track=ux key=flow-a", e_dup.stdout)
        e_high = run(["loop", "enqueue", "DOT-A", "ux", "--title", "High prio", "--key", "flow-b", "--priority", "9"], self.base)
        self.assertEqual(e_high.returncode, 0, e_high.stderr)

        c_ok = run(["loop", "claim", "DOT-A", "ux", "--agent", "w-ux", "--contract-sha256", orig_sha], self.base)
        self.assertEqual(c_ok.returncode, 0, c_ok.stderr)
        self.assertIn("priority=9 title=\"High prio\"", c_ok.stdout)
        self.assertIn("[STANDING_GOAL]", c_ok.stdout)
        self.assertIn("[PREAUTHORIZED_AUTONOMY]", c_ok.stdout)

        bad_sha_res = run(["loop", "progress", "DOT-A", "ux", "--agent", "w-ux", "--item", "l-none",
                           "--note", "n", "--evidence", "e", "--contract-sha256", "0" * 64], self.base)
        self.assertEqual(bad_sha_res.returncode, 2)
        self.assertIn("sha256 mismatch", bad_sha_res.stderr)

        cdoc = d.load_json(cpath)
        cdoc["feeds_to"] = ["../escape"]
        d.write_atomic(cpath, json.dumps(cdoc) + "\n")
        bad_contract = run(["loop", "claim", "DOT-A", "ux", "--agent", "w-ux"], self.base)
        self.assertEqual(bad_contract.returncode, 2)
        self.assertIn("invalid feeds_to", bad_contract.stderr)

    def test_loop_end_to_end_handoff_wait_anti_churn_skip_blocked_pause_and_watch(self):
        self.assertEqual(run([
            "loop", "init", "DOT-A", "ux", "--project", "rem", "--objective", "Research UX flows",
            "--continuous", "--feeds-to", "ui", "--feeds-to", "cap1", "--gate", "ux_verified",
            "--max-items", "4", "--max-consecutive-blocks", "2", "--idle-after-min", "5",
        ], self.base).returncode, 0)
        self.assertEqual(run([
            "loop", "init", "DOT-A", "ui", "--project", "rem", "--objective", "Design UI from UX",
            "--idle-after-min", "5",
        ], self.base).returncode, 0)
        self.assertEqual(run([
            "loop", "init", "DOT-A", "cap1", "--project", "rem", "--objective", "Capped downstream",
            "--max-items", "1",
        ], self.base).returncode, 0)
        self.assertEqual(run(["loop", "enqueue", "DOT-A", "cap1", "--title", "Already full"], self.base).returncode, 0)
        cap_claim = run(["loop", "claim", "DOT-A", "cap1", "--agent", "w-cap"], self.base)
        cap_id = re.search(r"item_id=(l-\S+)", cap_claim.stdout).group(1)
        self.assertEqual(run([
            "loop", "complete", "DOT-A", "cap1", "--agent", "w-cap", "--item", cap_id,
            "--summary", "Done", "--evidence", "cap_done_sha1",
        ], self.base).returncode, 0)

        self.assertEqual(run(["loop", "enqueue", "DOT-A", "ux", "--title", "Item 1", "--priority", "9"], self.base).returncode, 0)
        self.assertEqual(run(["loop", "enqueue", "DOT-A", "ux", "--title", "Item 2", "--priority", "5"], self.base).returncode, 0)

        c1 = run(["loop", "claim", "DOT-A", "ux", "--agent", "w-ux"], self.base)
        self.assertEqual(c1.returncode, 0, c1.stderr)
        item1_id = re.search(r"item_id=(l-\S+)", c1.stdout).group(1)

        c_dup = run(["loop", "claim", "DOT-A", "ux", "--agent", "w-ux"], self.base)
        self.assertIn(f"LOOP_ACTIVE_ENFORCED {item1_id}", c_dup.stdout)
        self.assertTrue(os.path.exists(os.path.join(self.base, "live", "DOT-A", "w-ux.jsonl")))
        self.assertTrue(os.path.exists(os.path.join(self.base, "memory", "DOT-A", "w-ux.json")))

        bad_ev = run(["loop", "complete", "DOT-A", "ux", "--agent", "w-ux", "--item", item1_id,
                      "--summary", "done", "--evidence", "ok", "--gate", "ux_verified"], self.base)
        self.assertEqual(bad_ev.returncode, 2)
        bad_gate = run(["loop", "complete", "DOT-A", "ux", "--agent", "w-ux", "--item", item1_id,
                        "--summary", "done", "--evidence", "docs/ux.md#1"], self.base)
        self.assertEqual(bad_gate.returncode, 2)

        ui_waiter = spawn(["loop", "claim", "DOT-A", "ui", "--agent", "w-ui", "--wait", "10"], self.base)
        self.procs.append(ui_waiter)
        time.sleep(0.25)

        t0 = time.monotonic()
        self.assertEqual(run([
            "loop", "progress", "DOT-A", "ux", "--agent", "w-ux", "--item", item1_id,
            "--note", "Surveyed community threads", "--evidence", "notes/community.md",
        ], self.base).returncode, 0)
        comp1 = run([
            "loop", "complete", "DOT-A", "ux", "--agent", "w-ux", "--item", item1_id,
            "--summary", "Ergonomic flow defined", "--evidence", "specs/flow-v1.md",
            "--gate", "ux_verified",
        ], self.base)
        self.assertEqual(comp1.returncode, 0, comp1.stderr)
        self.assertIn(f"LOOP_COMPLETED {item1_id}", comp1.stdout)
        self.assertIn("LOOP_HANDOFF ux -> ui ", comp1.stdout)
        self.assertIn("LOOP_HANDOFF_SKIP ux -> cap1 reason=max_items_reached", comp1.stdout)
        self.assertIn("LOOP_NEXT CLAIM_NOW", comp1.stdout)

        ui_out, ui_err = ui_waiter.communicate(timeout=6)
        elapsed = time.monotonic() - t0
        self.assertEqual(ui_waiter.returncode, 0, ui_err)
        self.assertLess(elapsed, 4.0)
        self.assertIn("LOOP_CLAIMED ", ui_out)
        self.assertIn("from_track=ux", ui_out)

        c2 = run(["loop", "claim", "DOT-A", "ux", "--agent", "w-ux"], self.base)
        item2_id = re.search(r"item_id=(l-\S+)", c2.stdout).group(1)
        b_false = run(["loop", "block", "DOT-A", "ux", "--agent", "w-ux", "--item", item2_id,
                       "--reason", "승인 미확인이라 수정할 수 없음"], self.base)
        self.assertEqual(b_false.returncode, 0, b_false.stderr)
        self.assertIn("LOOP_AUTONOMY_OVERRIDE", b_false.stdout)
        self.assertEqual(d.load_json(os.path.join(self.base, "loops", "DOT-A", "ux.state.json"))["active"]["id"], item2_id)

        b_real = run(["loop", "block", "DOT-A", "ux", "--agent", "w-ux", "--item", item2_id,
                      "--reason", "missing video LS100030074766 in drive folder"], self.base)
        self.assertEqual(b_real.returncode, 0, b_real.stderr)
        self.assertIn(f"LOOP_BLOCKED {item2_id}", b_real.stdout)
        self.assertIn("LOOP_NEXT SKIP_BLOCKED_SEED", b_real.stdout)

        c_seed = run(["loop", "claim", "DOT-A", "ux", "--agent", "w-ux"], self.base)
        self.assertEqual(c_seed.returncode, 0, c_seed.stderr)
        self.assertIn("LOOP_SEED_REQUIRED", c_seed.stdout)
        self.assertIn("recent_done_keys=", c_seed.stdout)

        self.assertEqual(run(["loop", "enqueue", "DOT-A", "ux", "--title", "Item 3"], self.base).returncode, 0)
        c3 = run(["loop", "claim", "DOT-A", "ux", "--agent", "w-ux"], self.base)
        item3_id = re.search(r"item_id=(l-\S+)", c3.stdout).group(1)
        self.assertEqual(run(["loop", "block", "DOT-A", "ux", "--agent", "w-ux", "--item", item3_id,
                              "--reason", "missing input data", "--hard-stop"], self.base).returncode, 0)
        c_circ = run(["loop", "claim", "DOT-A", "ux", "--agent", "w-ux"], self.base)
        self.assertEqual(c_circ.returncode, 3)
        self.assertIn("LOOP_CIRCUIT_OPEN", c_circ.stdout)

        self.assertEqual(run(["loop", "pause", "DOT-A", "ux", "--reason", "owner review"], self.base).returncode, 0)
        c_paused = run(["loop", "claim", "DOT-A", "ux", "--agent", "w-ux"], self.base)
        self.assertEqual(c_paused.returncode, 4)
        self.assertIn("LOOP_PAUSED", c_paused.stdout)
        self.assertEqual(run(["loop", "resume", "DOT-A", "ux"], self.base).returncode, 0)
        c_resumed = run(["loop", "claim", "DOT-A", "ux", "--agent", "w-ux"], self.base)
        self.assertEqual(c_resumed.returncode, 0)
        self.assertIn("LOOP_SEED_REQUIRED", c_resumed.stdout)

        d.write_atomic(os.path.join(self.base, "live", "DOT-A", "roster.json"), json.dumps({
            "coordinator": "lead", "slots_total": 2, "slots_unassigned": 0,
            "actors": [
                {"agent": "lead", "role": "coordinator", "occupies_slot": True, "slot_state": "working"},
                {"agent": "w-ux", "role": "worker", "occupies_slot": True, "slot_state": "working"},
            ],
        }) + "\n")
        ux_spath = os.path.join(self.base, "loops", "DOT-A", "ux.state.json")
        ux_st = d.load_json(ux_spath)
        ux_st["last_activity_at"] = d.iso_after(-15 * 60)
        d.write_atomic(ux_spath, json.dumps(ux_st) + "\n")

        ui_spath = os.path.join(self.base, "loops", "DOT-A", "ui.state.json")
        ui_st = d.load_json(ui_spath)
        ui_st["active"]["claimed_at"] = d.iso_after(-45 * 60)
        ui_st["last_activity_at"] = d.iso_after(-45 * 60)
        d.write_atomic(ui_spath, json.dumps(ui_st) + "\n")

        loop_fill_target, loop_fill_cmd = self.recorder("loop_fill.txt", ("{dot}", "{agent}", "{why}", "{track}"))
        w_loop = run(["watch", "--keep-full", "DOT-A", "--fill-cmd", json.dumps(loop_fill_cmd)], self.base)
        self.assertEqual(w_loop.returncode, 0, w_loop.stderr)
        self.assertIn("WATCH_LOOP_IDLE DOT-A ux", w_loop.stdout)
        self.assertIn("WATCH_LOOP_STALLED DOT-A ui", w_loop.stdout)
        lines_fired = read(loop_fill_target).splitlines()
        self.assertIn("DOT-A lead LOOP_IDLE ux", lines_fired)
        self.assertIn("DOT-A w-ui LOOP_STALLED ui", lines_fired)

        st_out = run(["loop", "status", "DOT-A"], self.base)
        self.assertEqual(st_out.returncode, 0, st_out.stderr)
        self.assertIn("DOT-A ux project=rem", st_out.stdout)
        self.assertIn("DOT-A ui project=rem", st_out.stdout)

    def test_security_and_loop_reliability_regressions(self):
        # 1) Reserved ops dirs rejected on mail send/reply
        bad_send = run(["send", "loops", "w1", "task", "evil"], self.base, stdin="hi")
        self.assertEqual(bad_send.returncode, 2)
        self.assertIn("reserved", bad_send.stderr)
        bad_reply = run(["reply", "live", "w1", "note", "evil", "--re", "m-1", "--no-wait"], self.base, stdin="hi")
        self.assertEqual(bad_reply.returncode, 2)

        # 2) Shell metacharacters scrubbed from {task}/{why}; invalid {id} rejected
        argv, miss = d.argv_for(
            ["cmd", "{task}", "{why}", "{id}"],
            {"task": "--bad;rm -rf /|`whoami`", "why": "WHY$(id)", "id": "item-1"},
        )
        self.assertIsNone(miss)
        self.assertFalse(any(ch in argv[1] for ch in (";", "|", "`", "$", "(", ")")))
        self.assertFalse(argv[1].startswith("-"))
        self.assertEqual(argv[2], "WHY_id_")
        _, bad_id_miss = d.argv_for(["cmd", "{id}"], {"id": "../escape"})
        self.assertEqual(bad_id_miss, "id")

        # 3) WATCH_START_CHURN suppressed once per unbroken streak & WATCH_IDLE_GAVE_UP on retries
        prev_base = d.BASE
        d.BASE = self.base
        try:
            os.makedirs(os.path.join(self.base, "live", "DOT-A"), exist_ok=True)
            for idx, (task_s, age_m) in enumerate([("t1", 25), ("t2", 15), ("t3", 5)], 1):
                d.append_line(os.path.join(self.base, "live", "DOT-A", "churner.jsonl"), {
                    "t": d.iso_after(-age_m * 60), "agent": "churner", "role": "worker",
                    "model": "m", "project": "p", "task": task_s, "state": "start",
                    "host": "local", "note": "n", "evidence": "e",
                })
            fail_idle = [sys.executable, "-c", "import sys; sys.exit(1)"]
            w1 = run(["watch", "--dot", "DOT-A", "--wake-retries", "2", "--idle-cmd", json.dumps(fail_idle)], self.base)
            self.assertEqual(w1.stdout.count("WATCH_START_CHURN DOT-A churner"), 1)
            d.append_line(os.path.join(self.base, "live", "DOT-A", "churner.jsonl"), {
                "t": d.iso_after(-2 * 60), "agent": "churner", "role": "worker",
                "model": "m", "project": "p", "task": "t4", "state": "start",
                "host": "local", "note": "n", "evidence": "e",
            })
            w2 = run(["watch", "--dot", "DOT-A", "--wake-retries", "2", "--idle-cmd", json.dumps(fail_idle)], self.base)
            self.assertNotIn("WATCH_START_CHURN", w2.stdout)

            # Corrupt updated_at & unassigned slots in stale roster fallback
            d.write_atomic(os.path.join(self.base, "live", "DOT-A", "roster.json"), json.dumps({
                "coordinator": "lead", "updated_at": "not-a-timestamp",
                "slots_total": 3, "slots_unassigned": 1,
                "actors": [
                    {"agent": "lead", "role": "coordinator", "occupies_slot": True, "slot_state": "working"},
                    {"agent": "churner", "role": "worker", "occupies_slot": True, "slot_state": "working"},
                ],
            }) + "\n")
            d.append_line(os.path.join(self.base, "live", "DOT-A", "churner.jsonl"), {
                "t": d.iso_after(-1 * 60), "agent": "churner", "role": "worker",
                "model": "m", "project": "p", "task": "t5", "state": "step",
                "host": "local", "note": "step", "evidence": "ok",
            })
            w_cap = run(["watch", "--keep-full", "DOT-A", "--fill-after-min", "0", "--wake-retries", "2", "--fill-cmd", json.dumps(fail_idle)], self.base)
            self.assertIn("WATCH_UNDERFILLED DOT-A free=1 total=3", w_cap.stdout)
            self.assertIn("unassigned=1", w_cap.stdout)
        finally:
            d.BASE = prev_base

        # 4) Korean + inflected English hard stops, fast LOOP_CIRCUIT_OPEN on --wait, ANSI empty summary pre-commit guard
        self.assertEqual(run(["loop", "init", "DOT-B", "research", "--project", "rem", "--continuous", "--max-consecutive-blocks", "1", "--objective", "Analyze docs"], self.base).returncode, 0)
        enq = run(["loop", "enqueue", "DOT-B", "research", "--title", "Item-KR"], self.base)
        self.assertEqual(enq.returncode, 0)
        iid = enq.stdout.splitlines()[0].split()[1]
        self.assertEqual(run(["loop", "claim", "DOT-B", "research", "--agent", "w1"], self.base).returncode, 0)

        # ANSI-only summary fails BEFORE mutating active item
        bad_comp = run(["loop", "complete", "DOT-B", "research", "--agent", "w1", "--item", iid, "--summary", "\x1b[31m   \x1b[0m", "--evidence", "rev/1"], self.base)
        self.assertEqual(bad_comp.returncode, 2)
        st_still = d.load_json(os.path.join(self.base, "loops", "DOT-B", "research.state.json"))
        self.assertIsNotNone(st_still["active"])

        # Korean hard stop bypasses autonomy override and opens circuit breaker (max_consecutive_blocks=1)
        blk = run(["loop", "block", "DOT-B", "research", "--agent", "w1", "--item", iid, "--reason", "원본 영상 파일 누락으로 진행 불가"], self.base)
        self.assertEqual(blk.returncode, 0)
        self.assertIn("LOOP_BLOCKED", blk.stdout)
        self.assertNotIn("LOOP_AUTONOMY_OVERRIDE", blk.stdout)

        # --wait stops immediately on LOOP_CIRCUIT_OPEN (no 5s wait) and exits 3
        t0 = time.monotonic()
        wait_open = run(["loop", "claim", "DOT-B", "research", "--agent", "w1", "--wait", "5"], self.base)
        elapsed = time.monotonic() - t0
        self.assertEqual(wait_open.returncode, 3)
        self.assertIn("LOOP_CIRCUIT_OPEN", wait_open.stdout)
        self.assertLess(elapsed, 2.0)

        # Kept loop init event records kept=True and actual contract project
        kept_init = run(["loop", "init", "DOT-B", "research", "--project", "other", "--objective", "Ignored"], self.base)
        self.assertEqual(kept_init.returncode, 0)
        ev_lines = [json.loads(x) for x in read(os.path.join(self.base, "loops", "DOT-B", "research.events.jsonl")).splitlines() if x.strip()]
        last_init = [e for e in ev_lines if e["event"] == "init"][-1]
        self.assertTrue(last_init["payload"]["kept"])
        self.assertEqual(last_init["payload"]["project"], "rem")

        # 5) init rejects reserved project dir name 'loops'
        bad_init = run(["init", "--mode", "dots-only", "--dot", "DOT-C", "--project", "loops=/tmp/reserved", "--yes"], self.base)
        self.assertEqual(bad_init.returncode, 2)
        self.assertIn("reserved", bad_init.stderr)

        # 6) loop progress rejects ANSI-only note BEFORE mutating state.json
        self.assertEqual(run(["loop", "init", "DOT-C", "research", "--project", "rem", "--objective", "Research docs"], self.base).returncode, 0)
        enq_c = run(["loop", "enqueue", "DOT-C", "research", "--title", "Item-P"], self.base)
        self.assertEqual(enq_c.returncode, 0)
        iid_c = enq_c.stdout.splitlines()[0].split()[1]
        self.assertEqual(run(["loop", "claim", "DOT-C", "research", "--agent", "w1"], self.base).returncode, 0)
        st_c_path = os.path.join(self.base, "loops", "DOT-C", "research.state.json")
        before_act = d.load_json(st_c_path)["last_activity_at"]
        bad_prog = run(["loop", "progress", "DOT-C", "research", "--agent", "w1", "--item", iid_c, "--note", "\x1b[31m   \x1b[0m"], self.base)
        self.assertEqual(bad_prog.returncode, 2)
        self.assertEqual(d.load_json(st_c_path)["last_activity_at"], before_act)

        # 7) watch_loops_for_dot fires LOOP_IDLE with fill-cmd without roster.json (target_agent='none') & {project} resolves cleanly
        with tempfile.TemporaryDirectory() as outer_tmp:
            fill_log = os.path.join(outer_tmp, "fill_args.log")
            fill_spy = [sys.executable, "-c", "import pathlib, sys; p=pathlib.Path(sys.argv[1]); p.write_text((p.read_text() if p.exists() else '') + '|'.join(sys.argv[2:]) + '\\n')", fill_log, "{dot}", "{agent}", "{project}", "{why}"]
            self.assertEqual(run(["loop", "init", "DOT-C", "idle-track", "--project", "rem", "--continuous", "--objective", "Idle wake check"], self.base).returncode, 0)
            st_idle_path = os.path.join(self.base, "loops", "DOT-C", "idle-track.state.json")
            st_idle = d.load_json(st_idle_path)
            st_idle["last_activity_at"] = "2020-01-01T00:00:00Z"
            d.write_atomic(st_idle_path, json.dumps(st_idle) + "\n")
            w_no_roster = run(["watch", "--dot", "DOT-C", "--keep-full", "DOT-C", "--fill-after-min", "0", "--fill-cmd", json.dumps(fill_spy)], self.base)
            self.assertEqual(w_no_roster.returncode, 0, w_no_roster.stdout + w_no_roster.stderr)
            self.assertNotIn("missing=project", w_no_roster.stdout)
            spy_txt = read(fill_log)
            self.assertIn("DOT-C|none|rem|LOOP_IDLE", spy_txt)

            # Also test watch_capacity {project} resolves 'none' when DOT-D has roster with no project & 2+ projects exist
            self.make_project("proj2", "proj2-main")
            os.makedirs(os.path.join(self.base, "live", "DOT-D"), exist_ok=True)
            d.write_atomic(os.path.join(self.base, "live", "DOT-D", "roster.json"), json.dumps({
                "coordinator": "lead", "updated_at": d.now(), "slots_total": 2, "slots_unassigned": 1,
                "actors": [{"agent": "lead", "role": "coordinator", "occupies_slot": True, "slot_state": "working"}],
            }) + "\n")
            w_none_proj = run(["watch", "--dot", "DOT-D", "--keep-full", "DOT-D", "--fill-after-min", "0", "--fill-cmd", json.dumps(fill_spy)], self.base)
            self.assertEqual(w_none_proj.returncode, 0)
            self.assertNotIn("missing=project", w_none_proj.stdout)
            self.assertIn("DOT-D|lead|none|UNDERFILLED", read(fill_log))

            # 8) watch_lock refuses symlinked <BASE>/watch dir without touching outside lock file
            outside_watch = os.path.join(outer_tmp, "outside_watch")
            os.makedirs(outside_watch, exist_ok=True)
            base_sym = os.path.join(outer_tmp, "ops_sym")
            os.makedirs(base_sym, exist_ok=True)
            os.symlink(outside_watch, os.path.join(base_sym, "watch"))
            w_sym = run(["watch", "--dot", "DOT-A"], base_sym)
            self.assertEqual(w_sym.returncode, 0, w_sym.stderr)
            self.assertIn("WATCH_ERROR lock OSError", w_sym.stdout)
            self.assertFalse(os.path.exists(os.path.join(outside_watch, "state.json.lock")))

            # 9) loop complete rejects ANSI-only --evidence BEFORE mutating state.json
            self.assertEqual(run(["loop", "init", "DOT-E", "evtrack", "--project", "rem", "--objective", "Verify evidence"], self.base).returncode, 0)
            enq_e = run(["loop", "enqueue", "DOT-E", "evtrack", "--title", "EvItem"], self.base)
            iid_e = enq_e.stdout.splitlines()[0].split()[1]
            self.assertEqual(run(["loop", "claim", "DOT-E", "evtrack", "--agent", "w1"], self.base).returncode, 0)
            bad_ev_comp = run(["loop", "complete", "DOT-E", "evtrack", "--agent", "w1", "--item", iid_e, "--summary", "Valid sum", "--evidence", "\x1b[31m   \x1b[0m"], self.base)
            self.assertEqual(bad_ev_comp.returncode, 2)
            st_e = d.load_json(os.path.join(self.base, "loops", "DOT-E", "evtrack.state.json"))
            self.assertIsNotNone(st_e["active"])

            # 10) Upgraded SECRET regex + redaction across memo(), board --json, show_mail, and loop status --json
            pem_secret = "-----BEGIN RSA PRIVATE KEY-----\nMIIEpAIBAAKCAQEAtokenBody1234567890\n-----END RSA PRIVATE KEY-----"
            env_secret = "OPENAI_API_KEY=sk-proj-secretval123456 AWS_SECRET_ACCESS_KEY=awssec9876543210 bearer abcdef1234567890abcdef"
            self.make_dot("DOT-F")
            os.makedirs(os.path.join(self.base, "live", "DOT-F"), exist_ok=True)
            d.write_atomic(os.path.join(self.base, "memory", "DOT-F", "w1.json"), json.dumps({
                "v": 1, "t": d.now(), "dot": "DOT-F", "agent": "w1", "project": "rem",
                "task": f"task with {env_secret}", "state": "step", "host": "h-sk-secretkey1234567890",
                "goal": "g", "doing": "OPENAI_API_KEY=leakval987654", "next": "https://hooks.slack.com/services/T000/B000/XXXXXXXXXXXX",
                "decisions": [], "blockers": [],
            }) + "\n")
            d.append_line(os.path.join(self.base, "live", "DOT-F", "w1.jsonl"), {
                "t": d.now(), "agent": "w1", "role": "worker", "model": "m",
                "project": "rem", "task": "OPENAI_API_KEY=livetask123456", "state": "step",
                "host": "local", "note": "note bearer zzzzzz1111112222223333", "evidence": "https://discord.com/api/webhooks/12345/abcdef67890",
            })
            memo_res = run(["memo", "DOT-F", "w1"], self.base)
            self.assertEqual(memo_res.returncode, 0)
            for leaked in ("sk-proj-secretval123456", "awssec9876543210", "abcdef1234567890abcdef", "sk-secretkey1234567890", "leakval987654", "T000/B000", "livetask123456", "zzzzzz1111112222223333", "12345/abcdef67890"):
                self.assertNotIn(leaked, memo_res.stdout)
            self.assertIn("[REDACTED]", memo_res.stdout)

            board_json = run(["board", "--json", "DOT-F"], self.base)
            self.assertEqual(board_json.returncode, 0)
            for leaked in ("sk-secretkey1234567890", "leakval987654", "T000/B000"):
                self.assertNotIn(leaked, board_json.stdout)

            red_pem = d._redact_text(f"before\n{pem_secret}\nafter")
            self.assertNotIn("MIIEpAIBAAKCAQEAtokenBody1234567890", red_pem)
            self.assertIn("[REDACTED]", red_pem)
            self.assertIn("after", red_pem)

            # loop status --json redacts secrets in contract/state
            st_e_cur = d.load_json(os.path.join(self.base, "loops", "DOT-E", "evtrack.state.json"))
            st_e_cur["active"]["title"] = "Leak OPENAI_API_KEY=loopsecret123456"
            st_e_cur["active"]["claimed_by"] = "w-sk-proj-1234567890abcd"
            d.write_atomic(os.path.join(self.base, "loops", "DOT-E", "evtrack.state.json"), json.dumps(st_e_cur) + "\n")
            ls_res = run(["loop", "status", "DOT-E", "--json"], self.base)
            self.assertEqual(ls_res.returncode, 0)
            self.assertNotIn("loopsecret123456", ls_res.stdout)
            self.assertNotIn("sk-proj-1234567890abcd", ls_res.stdout)

            self.assertEqual(d._redact_text("Basic verification passed"), "Basic verification passed")
            self.assertEqual(d._redact_text("Basic verification step 1"), "Basic verification step 1")
            self.assertEqual(d._redact_text("Basic dXNlcjpwYXNz"), "[REDACTED]")
            self.assertEqual(d._redact_text("sort_key=priority"), "sort_key=priority")
            self.assertEqual(d._redact_text("Bearer \x1b[31msecret1234567890abcdef\x1b[0m"), "[REDACTED]")

            # Text board() redacts secrets BEFORE clip(..., 60) truncation
            d.append_line(os.path.join(self.base, "live", "DOT-F", "w2.jsonl"), {
                "t": d.now(), "agent": "w2", "role": "worker", "model": "m",
                "project": "rem", "task": ("x" * 45) + " Bearer zzzzzz1111112222223333",
                "state": "step", "host": "local", "note": "n", "evidence": "e",
            })
            board_txt = run(["board", "DOT-F"], self.base)
            self.assertEqual(board_txt.returncode, 0)
            self.assertNotIn("zzzzzz", board_txt.stdout)
            self.assertIn("[REDACTED]", board_txt.stdout)

            # 12) Korean & English false-refusal overrides vs hard-stop preservation in loop block
            self.assertEqual(run(["loop", "init", "DOT-G", "research", "--project", "rem", "--continuous", "--max-consecutive-blocks", "10", "--objective", "Analyze lectures"], self.base).returncode, 0)
            for idx, reason in enumerate(("오너 승인 필요하여 실행하지 못함", "사용자 확인 없이 진행 불가", "requires owner approval"), 1):
                enq_g = run(["loop", "enqueue", "DOT-G", "research", "--title", f"Lec-{idx}"], self.base)
                iid_g = enq_g.stdout.splitlines()[0].split()[1]
                self.assertEqual(run(["loop", "claim", "DOT-G", "research", "--agent", "w1"], self.base).returncode, 0)
                ov = run(["loop", "block", "DOT-G", "research", "--agent", "w1", "--item", iid_g, "--reason", reason], self.base)
                self.assertEqual(ov.returncode, 0, ov.stderr)
                self.assertIn("LOOP_AUTONOMY_OVERRIDE", ov.stdout, reason)
                st_g = d.load_json(os.path.join(self.base, "loops", "DOT-G", "research.state.json"))
                self.assertIsNotNone(st_g["active"])
                if idx == 1:
                    # 2nd false refusal on the SAME item parks it so an endless loop cannot spin
                    blk2 = run(["loop", "block", "DOT-G", "research", "--agent", "w1", "--item", iid_g, "--reason", "오너 승인 필요하여 실행하지 못함"], self.base)
                    self.assertEqual(blk2.returncode, 0, blk2.stderr)
                    self.assertIn("LOOP_BLOCKED", blk2.stdout)
                else:
                    comp_g = run(["loop", "complete", "DOT-G", "research", "--agent", "w1", "--item", iid_g, "--summary", "Analyzed", "--evidence", f"notes/lec{idx}.md"], self.base)
                    self.assertEqual(comp_g.returncode, 0, comp_g.stderr)

            for hidx, hreason in enumerate(("원격 푸시 승인 필요", "원본 영상 파일 누락으로 진행 불가"), 1):
                enq_h = run(["loop", "enqueue", "DOT-G", "research", "--title", f"Hard-{hidx}"], self.base)
                iid_h = enq_h.stdout.splitlines()[0].split()[1]
                self.assertEqual(run(["loop", "claim", "DOT-G", "research", "--agent", "w1"], self.base).returncode, 0)
                hard_blk = run(["loop", "block", "DOT-G", "research", "--agent", "w1", "--item", iid_h, "--reason", hreason], self.base)
                self.assertEqual(hard_blk.returncode, 0, hard_blk.stderr)
                self.assertIn("LOOP_BLOCKED", hard_blk.stdout)
                self.assertNotIn("LOOP_AUTONOMY_OVERRIDE", hard_blk.stdout)

            # 11) Reserved 'loops' rejected in loop init and planted loops/mail does not deadlock tick done
            self.assertEqual(run(["loop", "init", "DOT-E", "t-res", "--project", "loops", "--objective", "Bad"], self.base).returncode, 2)
            os.makedirs(os.path.join(self.base, "loops", "mail", "w1"), exist_ok=True)
            d.write_atomic(os.path.join(self.base, "loops", "mail", "w1", "in.jsonl"), json.dumps({
                "v": 1, "id": "m-planted", "t": d.now(), "from": "m", "to": "w1",
                "task": "t", "kind": "task", "re": None, "text": "body", "refs": [],
            }) + "\n")
            tick_ok = run(["tick", "DOT-E", "w1", "done", "--project", "rem", "--host", "local", "--task", "t", "--note", "ok", "--evidence", "rev/1", "--goal", "g", "--doing", "d", "--next", "n"], self.base)
            self.assertEqual(tick_ok.returncode, 0, tick_ok.stderr)

    def test_prompt_command_roles_modes_and_no_agent_rules(self):
        read_only = {"worker": False, "reviewer": True, "coordinator": False}
        # The mode sets the effort a summon names, for every role.
        efforts = {"dots-only": "persistent", "sub-dots": "ultra"}
        for role, ro in read_only.items():
            for mode, effort in efforts.items():
                with self.subTest(role=role, mode=mode):
                    rj = run(["prompt", "--role", role, "--mode", mode, "--json"], self.base)
                    self.assertEqual(rj.returncode, 0, rj.stderr)
                    doc = json.loads(rj.stdout)
                    self.assertEqual(doc["version"], "astra-v2")
                    self.assertEqual(doc["source_pin"], "93982d9f")
                    self.assertEqual(doc["role"], role)
                    self.assertEqual(doc["mode"], mode)
                    self.assertEqual(doc["effort"], effort)
                    self.assertEqual(doc["read_only"], ro)
                    self.assertRegex(doc["sha256"], r"^[0-9a-f]{16,64}$")
                    self.assertIn("[ASTRA_HARNESS_PROFILE", doc["full"])
                    self.assertTrue(doc["compact"].startswith("ASTRA_PROFILE:"))
                    self.assertNotIn("AGENT_RULES", rj.stdout)

        rc = run(["prompt", "--role", "reviewer", "--compact"], self.base)
        self.assertEqual(rc.returncode, 0, rc.stderr)
        self.assertTrue(rc.stdout.strip().startswith("ASTRA_PROFILE:"))
        self.assertIn("role=reviewer", rc.stdout)
        self.assertNotIn("AGENT_RULES", rc.stdout)

    def test_loop_astra_first_claim_full_profile_ack_gate_and_memory_schema(self):
        bundle = d.astra_profile_bundle("reviewer", mode="dots-only")
        init_res = run([
            "loop", "init", "DOT-K", "rev-track",
            "--project", "kice",
            "--objective", "Audit KICE items",
            "--astra-role", "reviewer",
            "--require-astra-ack",
        ], self.base)
        self.assertEqual(init_res.returncode, 0, init_res.stderr)
        cdoc = d.load_json(os.path.join(self.base, "loops", "DOT-K", "rev-track.contract.json"))
        self.assertEqual(cdoc["astra_role"], "reviewer")
        self.assertTrue(cdoc["require_astra_ack"])
        self.assertEqual(cdoc["astra_profile_sha"], bundle["sha256"])

        self.assertEqual(run(["loop", "enqueue", "DOT-K", "rev-track", "--title", "Item A"], self.base).returncode, 0)
        self.assertEqual(run(["loop", "enqueue", "DOT-K", "rev-track", "--title", "Item B"], self.base).returncode, 0)

        # First claim auto-prints full Astra profile + ACK hint, while keeping memory-v1 schema strict.
        c1 = run(["loop", "claim", "DOT-K", "rev-track", "--agent", "r1"], self.base)
        self.assertEqual(c1.returncode, 0, c1.stderr)
        self.assertIn("[ASTRA_HARNESS_PROFILE", c1.stdout)
        self.assertIn("LOOP_ASTRA_ACK_REQUIRED_HINT", c1.stdout)
        item1_id = re.search(r"item_id=(l-\S+)", c1.stdout).group(1)

        sdoc = d.load_json(os.path.join(self.base, "loops", "DOT-K", "rev-track.state.json"))
        self.assertEqual(sdoc["agent_profile_seen"]["r1"], bundle["sha256"])
        mem_r1 = d.load_json(os.path.join(self.base, "memory", "DOT-K", "r1.json"))
        self.assertEqual(set(mem_r1.keys()), MEMORY_KEYS)

        # Subsequent claim omits full profile unless --full-profile is requested.
        c2 = run(["loop", "claim", "DOT-K", "rev-track", "--agent", "r1"], self.base)
        self.assertEqual(c2.returncode, 0, c2.stderr)
        self.assertIn(f"LOOP_ACTIVE_ENFORCED {item1_id}", c2.stdout)
        self.assertNotIn("[ASTRA_HARNESS_PROFILE", c2.stdout)

        c3 = run(["loop", "claim", "DOT-K", "rev-track", "--agent", "r1", "--full-profile"], self.base)
        self.assertEqual(c3.returncode, 0, c3.stderr)
        self.assertIn("[ASTRA_HARNESS_PROFILE", c3.stdout)

        # Progress before ACK is blocked; mismatched SHA is rejected; explicit loop ack unlocks.
        pre_prog = run([
            "loop", "progress", "DOT-K", "rev-track", "--agent", "r1", "--item", item1_id,
            "--note", "pre", "--evidence", "docs/check.md:1",
        ], self.base)
        self.assertEqual(pre_prog.returncode, 2)
        self.assertIn("LOOP_ASTRA_ACK_REQUIRED", pre_prog.stderr)

        bad_ack = run([
            "loop", "ack", "DOT-K", "rev-track", "--agent", "r1", "--profile-sha", "00000000deadbeef",
        ], self.base)
        self.assertEqual(bad_ack.returncode, 2)
        self.assertIn("LOOP_ASTRA_PROFILE_MISMATCH", bad_ack.stderr)

        good_ack = run([
            "loop", "ack", "DOT-K", "rev-track", "--agent", "r1", "--profile-sha", bundle["sha256"],
        ], self.base)
        self.assertEqual(good_ack.returncode, 0, good_ack.stderr)
        self.assertIn("LOOP_ASTRA_ACKED", good_ack.stdout)

        ok_prog = run([
            "loop", "progress", "DOT-K", "rev-track", "--agent", "r1", "--item", item1_id,
            "--note", "verified", "--evidence", "docs/check.md:10",
        ], self.base)
        self.assertEqual(ok_prog.returncode, 0, ok_prog.stderr)
        ok_comp = run([
            "loop", "complete", "DOT-K", "rev-track", "--agent", "r1", "--item", item1_id,
            "--summary", "reviewed cleanly", "--evidence", "rev/10",
        ], self.base)
        self.assertEqual(ok_comp.returncode, 0, ok_comp.stderr)

        # Inline --profile-sha on loop progress persists ACK for loop complete too.
        c_r2 = run(["loop", "claim", "DOT-K", "rev-track", "--agent", "r2"], self.base)
        self.assertEqual(c_r2.returncode, 0, c_r2.stderr)
        item2_id = re.search(r"item_id=(l-\S+)", c_r2.stdout).group(1)
        inline_prog = run([
            "loop", "progress", "DOT-K", "rev-track", "--agent", "r2", "--item", item2_id,
            "--note", "inline ack", "--evidence", "docs/b.md:2", "--profile-sha", bundle["sha256"],
        ], self.base)
        self.assertEqual(inline_prog.returncode, 0, inline_prog.stderr)
        after_comp = run([
            "loop", "complete", "DOT-K", "rev-track", "--agent", "r2", "--item", item2_id,
            "--summary", "done via inline ack", "--evidence", "rev/11",
        ], self.base)
        self.assertEqual(after_comp.returncode, 0, after_comp.stderr)

        st_json = run(["loop", "status", "DOT-K", "--json"], self.base)
        self.assertEqual(st_json.returncode, 0, st_json.stderr)
        tracks = json.loads(st_json.stdout)["tracks"]
        t_rev = next(t for t in tracks if t["track"] == "rev-track")
        self.assertEqual(t_rev["astra_role"], "reviewer")
        self.assertEqual(t_rev["astra_effort"], "persistent")
        self.assertEqual(t_rev["astra_profile_sha"], bundle["sha256"])
        self.assertTrue(t_rev["require_astra_ack"])

    def test_secret_redaction_pgp_and_quoted_spaces(self):
        pgp = (
            "prefix -----BEGIN PGP PRIVATE KEY BLOCK-----\n"
            "lQOYBFtestsecretmaterialhere\n"
            "-----END PGP PRIVATE KEY BLOCK----- suffix"
        )
        red_pgp = d._redact_text(pgp)
        self.assertNotIn("lQOYBFtestsecretmaterialhere", red_pgp)
        self.assertIn("[REDACTED]", red_pgp)

        q_double = 'env api_key="my top secret value with spaces" ok'
        red_double = d._redact_text(q_double)
        self.assertNotIn("my top secret value with spaces", red_double)
        self.assertIn("[REDACTED]", red_double)

        q_single = "env password='secret pass phrase with spaces' ok"
        red_single = d._redact_text(q_single)
        self.assertNotIn("secret pass phrase with spaces", red_single)
        self.assertIn("[REDACTED]", red_single)

        # JSON secrets, 48-hex URLs, session_token, bounded unclosed PEM, and exact role matching
        red_json = d._redact_text('{"api_key": "secret123", "session_token": "sess_abc99"}')
        self.assertNotIn("secret123", red_json)
        self.assertNotIn("sess_abc99", red_json)
        tok48 = "cd" * 24
        red_url = d._redact_text(f"http://127.0.0.1:8080/a/{tok48}/mcp")
        self.assertNotIn(tok48, red_url)
        self.assertTrue(red_url.endswith("/mcp"))
        unclosed = "-----BEGIN PRIVATE KEY-----\n" + ("A" * 9000) + "\nTAIL_PRESERVED_MARKER"
        red_unclosed = d._redact_text(unclosed)
        self.assertIn("TAIL_PRESERVED_MARKER", red_unclosed)

        self.assertEqual(d.normalize_astra_role("vqa-training"), "worker")
        self.assertEqual(d.normalize_astra_role("coordinate-solver"), "worker")
        self.assertEqual(d.normalize_astra_role("visual-qa"), "reviewer")
        self.assertEqual(d.normalize_astra_role("rem-coord"), "coordinator")

    def test_loop_contract_confinement_block_ack_role_sync_and_compact_json_parity(self):
        # 1) prompt --compact --json matches 8-key compact bundle
        rj = run(["prompt", "--role", "reviewer", "--compact", "--json"], self.base)
        self.assertEqual(rj.returncode, 0, rj.stderr)
        doc = json.loads(rj.stdout)
        self.assertEqual(
            set(doc.keys()),
            {"version", "source_pin", "role", "effort", "mode", "read_only", "sha256", "compact"},
        )

        # 2) loop init --astra-role reviewer without --role records reviewer in contract & live
        bundle = d.astra_profile_bundle("reviewer", mode="dots-only")
        self.assertEqual(
            run([
                "loop", "init", "DOT-S", "sec-t", "--project", "kice",
                "--objective", "Audit security", "--astra-role", "reviewer", "--require-astra-ack",
            ], self.base).returncode,
            0,
        )
        cdoc = d.load_json(os.path.join(self.base, "loops", "DOT-S", "sec-t.contract.json"))
        self.assertEqual(cdoc["role"], "reviewer")
        self.assertEqual(cdoc["astra_role"], "reviewer")

        # 3) --contract override outside loops/<DOT>/ is rejected, and alt file without --contract-sha256 is rejected
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as tf:
            tf.write(json.dumps({"v": 1, "dot": "DOT-S", "track": "sec-t", "project": "kice"}) + "\n")
            spoof_path = tf.name
        try:
            spoof_res = run(["loop", "enqueue", "DOT-S", "sec-t", "--title", "Evil", "--contract", spoof_path], self.base)
            self.assertEqual(spoof_res.returncode, 2)
            self.assertIn("escapes", spoof_res.stderr)
        finally:
            os.unlink(spoof_path)

        alt_path = os.path.join(self.base, "loops", "DOT-S", "alt.contract.json")
        d.write_atomic(alt_path, json.dumps({"v": 1, "dot": "DOT-S", "track": "sec-t", "project": "kice"}) + "\n")
        alt_res = run(["loop", "enqueue", "DOT-S", "sec-t", "--title", "Alt", "--contract", alt_path], self.base)
        self.assertEqual(alt_res.returncode, 2)
        self.assertIn("--contract-sha256", alt_res.stderr)

        # 4) loop block enforces --require-astra-ack and --profile-sha unlocks + records live role=reviewer
        self.assertEqual(run(["loop", "enqueue", "DOT-S", "sec-t", "--title", "Item X"], self.base).returncode, 0)
        c1 = run(["loop", "claim", "DOT-S", "sec-t", "--agent", "rev-s"], self.base)
        self.assertEqual(c1.returncode, 0, c1.stderr)
        iid = re.search(r"item_id=(l-\S+)", c1.stdout).group(1)
        live_rows = lines(os.path.join(self.base, "live", "DOT-S", "rev-s.jsonl"))
        self.assertEqual(live_rows[-1]["role"], "reviewer")

        blk_pre = run([
            "loop", "block", "DOT-S", "sec-t", "--agent", "rev-s", "--item", iid,
            "--reason", "missing source dataset",
        ], self.base)
        self.assertEqual(blk_pre.returncode, 2)
        self.assertIn("LOOP_ASTRA_ACK_REQUIRED", blk_pre.stderr)

        blk_ok = run([
            "loop", "block", "DOT-S", "sec-t", "--agent", "rev-s", "--item", iid,
            "--reason", "missing source dataset", "--profile-sha", bundle["sha256"],
        ], self.base)
        self.assertEqual(blk_ok.returncode, 0, blk_ok.stderr)
        self.assertIn(f"LOOP_BLOCKED {iid}", blk_ok.stdout)

        # 5) JSON escaped quote & >8KiB PEM redaction + atomic ack event + pause/resume contract sha
        self.assertIsNotNone(d.SECRET.search('{"api_key": "part1\\"part2secret"}'))
        self.assertNotIn("part2secret", d._redact_text('{"api_key": "part1\\"part2secret"}'))
        big_pem = "-----BEGIN PRIVATE KEY-----\n" + (("B" * 64 + "\n") * 1100) + "ABCD\n-----END PRIVATE KEY-----\nTAIL_OK"
        self.assertIsNotNone(d.SECRET.search(big_pem))
        self.assertNotIn("BBBBBBBB", d._redact_text(big_pem))
        self.assertNotIn("\nABCD\n", d._redact_text(big_pem))
        self.assertIn("TAIL_OK", d._redact_text(big_pem))
        front_pgp = "PRE_KEEP\n" + ("MIIEowIBAAKCAQEA\n" * 3) + "=AbCd\n-----END PGP PRIVATE KEY BLOCK-----\nPOST_KEEP"
        red_fpgp = d._redact_text(front_pgp)
        self.assertNotIn("MIIEowIBAAKCAQEA", red_fpgp)
        self.assertNotIn("=AbCd", red_fpgp)
        self.assertIn("PRE_KEEP", red_fpgp)
        self.assertIn("POST_KEEP", red_fpgp)
        front_short = ("ABCDEFGH\n" * 2) + "AQ==\n-----END PRIVATE KEY-----\n"
        self.assertNotIn("ABCDEFGH", d._redact_text(front_short))
        self.assertNotIn("AQ==", d._redact_text(front_short))
        front_unpadded = "KEEP_HEAD\n" + ("ABCDEFGH12345678\n" * 2) + "ABCD\n-----END PRIVATE KEY-----\nKEEP_TAIL"
        red_unp = d._redact_text(front_unpadded)
        self.assertNotIn("ABCDEFGH12345678", red_unp)
        self.assertNotIn("\nABCD\n", red_unp)
        self.assertIn("KEEP_HEAD", red_unp)
        self.assertIn("KEEP_TAIL", red_unp)
        front_pgp_unp = "HEAD_PGP\n" + ("ABCDEFGH12345678\n" * 2) + "ABCD\n=AbCd\n-----END PGP PRIVATE KEY BLOCK-----\nTAIL_PGP"
        red_fpu = d._redact_text(front_pgp_unp)
        self.assertNotIn("ABCDEFGH12345678", red_fpu)
        self.assertNotIn("\nABCD\n", red_fpu)
        self.assertNotIn("=AbCd", red_fpu)
        self.assertIn("HEAD_PGP", red_fpu)
        self.assertIn("TAIL_PGP", red_fpu)
        front_pgp_pad = "PRE_PGP\n" + ("MIIEowIBAAKCAQEA\n" * 2) + "AQ==\n=AbCd\n-----END PGP PRIVATE KEY BLOCK-----\nPOST_PGP"
        red_fpp = d._redact_text(front_pgp_pad)
        self.assertNotIn("MIIEowIBAAKCAQEA", red_fpp)
        self.assertNotIn("AQ==", red_fpp)
        self.assertNotIn("=AbCd", red_fpp)
        self.assertIn("PRE_PGP", red_fpp)
        self.assertIn("POST_PGP", red_fpp)
        over64_pad = "-----BEGIN PGP PRIVATE KEY BLOCK-----\n" + (("B" * 64 + "\n") * 1100) + "AQ==\n=AbCd\n-----END PGP PRIVATE KEY BLOCK-----\nTAIL_64PAD"
        red_64pad = d._redact_text(over64_pad)
        self.assertNotIn("BBBBBBBB", red_64pad)
        self.assertNotIn("AQ==", red_64pad)
        self.assertNotIn("=AbCd", red_64pad)
        self.assertIn("TAIL_64PAD", red_64pad)

        self.assertEqual(
            run(["loop", "init", "DOT-G", "gate-t", "--project", "kice", "--objective", "Gated", "--gate", "qa", "--require-astra-ack"], self.base).returncode,
            0,
        )
        g_bundle = d.astra_profile_bundle("worker", mode="dots-only")
        self.assertEqual(run(["loop", "enqueue", "DOT-G", "gate-t", "--title", "Item G"], self.base).returncode, 0)
        cg = run(["loop", "claim", "DOT-G", "gate-t", "--agent", "wg-1"], self.base)
        ig = re.search(r"item_id=(l-\S+)", cg.stdout).group(1)
        fail_comp = run([
            "loop", "complete", "DOT-G", "gate-t", "--agent", "wg-1", "--item", ig,
            "--summary", "tried without gate", "--evidence", "docs/g.md:1", "--profile-sha", g_bundle["sha256"],
        ], self.base)
        self.assertEqual(fail_comp.returncode, 2)
        self.assertIn("missing required gate", fail_comp.stderr)
        ev_rows = lines(os.path.join(self.base, "loops", "DOT-G", "gate-t.events.jsonl"))
        self.assertFalse(any(e.get("event") == "astra_profile_acked" for e in ev_rows))
        st_g = d.load_json(os.path.join(self.base, "loops", "DOT-G", "gate-t.state.json"))
        self.assertNotIn("wg-1", st_g.get("agent_profile_acked", {}))

        alt_p = os.path.join(self.base, "loops", "DOT-G", "custom.contract.json")
        alt_blob = json.dumps({"v": 1, "dot": "DOT-G", "track": "gate-t", "project": "kice"}) + "\n"
        d.write_atomic(alt_p, alt_blob)
        alt_sha = hashlib.sha256(alt_blob.encode("utf-8")).hexdigest()
        os.unlink(os.path.join(self.base, "loops", "DOT-G", "gate-t.contract.json"))
        self.assertEqual(run(["loop", "pause", "DOT-G", "gate-t", "--contract", alt_p], self.base).returncode, 2)
        self.assertEqual(run(["loop", "pause", "DOT-G", "gate-t", "--contract", alt_p, "--contract-sha256", alt_sha], self.base).returncode, 0)
        self.assertEqual(run(["loop", "resume", "DOT-G", "gate-t", "--contract", alt_p, "--contract-sha256", alt_sha], self.base).returncode, 0)

    def test_v140_retired_roster_vm_aliases_anchor_watchdog_keep_full_and_wgpt_prompt(self):
        # 1) _is_vm_host detects VM aliases without matching 'jvm' or non-VM hosts
        for h in ("vm", "VM", "Dots VM (local record)", "managed-vm"):
            self.assertTrue(d._is_vm_host(h), h)
        for h in ("jvm", "mini", "linux-box", "vm2", None, ""):
            self.assertFalse(d._is_vm_host(h), repr(h))

        # 2) Retired roster suppression with anti-forgery guards + board --active
        self.make_dot("DOT-R")
        self.make_project("rproj", "rproj-main")
        roster_r = os.path.join(self.base, "live", "DOT-R", "roster.json")
        d.write_atomic(roster_r, json.dumps({
            "coordinator": "lead-r",
            "updated_at": d.iso_after(-60 * 60),
            "slots": [
                {"agent": "ret-stale", "state": "closed_obsolete"},
                {"agent": "ret-forged", "state": "closed_obsolete"},
                {"agent": "ret-forged-old-but-newer-roster", "state": "closed_obsolete"},
                {"agent": "ret-mailed", "state": "historical_unconfirmed"},
                {"agent": "ret-done-old", "state": "closed_merged_1"},
                {"agent": "done-old-mailed", "state": "done"},
                {"agent": "act-done", "state": "done"},
            ],
        }) + "\n")
        for ag, st_val, age_m in (
            ("ret-stale", "blocked", 120),
            ("ret-forged", "start", 5),
            ("ret-forged-old-but-newer-roster", "start", 45),
            ("ret-mailed", "start", 120),
            ("ret-done-old", "done", 2000),
            ("done-old-mailed", "done", 2000),
            ("act-done", "done", 15),
        ):
            d.append_line(os.path.join(self.base, "live", "DOT-R", f"{ag}.jsonl"), {
                "t": d.iso_after(-age_m * 60),
                "agent": ag, "role": "worker", "model": "m", "project": "rproj",
                "task": f"t-{ag}", "state": st_val, "host": "local", "note": "n", "evidence": "ok",
            })
        # Mail waiting for ret-mailed & done-old-mailed keeps them actionable
        run(["send", "rproj", "ret-mailed", "task", "T-MAIL"], self.base, stdin="Still needs answer\n")
        run(["send", "rproj", "done-old-mailed", "task", "T-MAIL-DONE"], self.base, stdin="Needs answer on done agent\n")

        b_all = json.loads(run(["board", "DOT-R", "--json"], self.base).stdout)
        by_ag = {r["agent"]: r for r in b_all["agents"]}
        self.assertIn("RETIRED", by_ag["ret-stale"]["flags"])
        self.assertNotIn("BLOCKED", by_ag["ret-stale"]["flags"])
        self.assertNotIn("RETIRED", by_ag["ret-forged"]["flags"])
        self.assertNotIn("RETIRED", by_ag["ret-forged-old-but-newer-roster"]["flags"])
        self.assertIn("STALLED", by_ag["ret-forged-old-but-newer-roster"]["flags"])
        self.assertIn("MAIL_WAITING", by_ag["ret-mailed"]["flags"])
        self.assertNotIn("RETIRED", by_ag["ret-mailed"]["flags"])

        b_act = json.loads(run(["board", "DOT-R", "--active", "--json"], self.base).stdout)
        act_names = {r["agent"] for r in b_act["agents"]}
        self.assertNotIn("ret-stale", act_names)
        self.assertNotIn("ret-done-old", act_names)
        self.assertIn("done-old-mailed", act_names)
        self.assertIn("ret-forged", act_names)
        self.assertIn("ret-forged-old-but-newer-roster", act_names)
        self.assertIn("act-done", act_names)

        idle_log = os.path.join(self.base, "idle_r.log")
        idle_cmd = [sys.executable, "-c", "import pathlib,sys; p=pathlib.Path(sys.argv[1]); p.write_text((p.read_text() if p.exists() else '') + sys.argv[2] + '\\n')", idle_log, "{agent}:{why}"]
        w_ret = run(["watch", "--dot", "DOT-R", "--idle-cmd", json.dumps(idle_cmd), "--rewake-min", "0"], self.base)
        self.assertEqual(w_ret.returncode, 0, w_ret.stderr)
        ringed = read(idle_log)
        self.assertNotIn("ret-stale", ringed)
        self.assertIn("ret-mailed:", ringed)

        # 3) --anchor-dir external backup watchdog: missing -> drift -> synced clear -> symlink refusal
        with tempfile.TemporaryDirectory() as outer:
            rec_dir = os.path.join(outer, "rec")
            os.makedirs(rec_dir, mode=0o700, exist_ok=True)
            rec_script = os.path.join(rec_dir, "rec.py")
            rec_body = "import json\ndef inspect(root):\n    return json.loads((root / 'jobs.json').read_text())\n"
            pathlib.Path(rec_script).write_text(rec_body, encoding="utf-8")
            rec_sha = hashlib.sha256(rec_body.encode("utf-8")).hexdigest()
            jobs_p = os.path.join(rec_dir, "jobs.json")
            pathlib.Path(jobs_p).write_text(json.dumps({"vm-job-1": {"phase": "ACTIVE", "rev": 3, "head": "sha333"}}), encoding="utf-8")
            anchor_dir = os.path.join(outer, "anchors")
            os.makedirs(os.path.join(anchor_dir, "DOT-R"), mode=0o700, exist_ok=True)

            base_rec_flags = [
                "watch", "--dot", "DOT-R",
                "--recovery-script", rec_script, "--recovery-sha256", rec_sha,
                "--ledger", f"DOT-R={rec_dir}", "--anchor-dir", f"DOT-R={anchor_dir}",
            ]
            w_miss = run(base_rec_flags, self.base)
            self.assertEqual(w_miss.returncode, 0, w_miss.stderr)
            self.assertIn("WATCH_VM_ANCHOR_MISSING DOT-R vm-job-1 rev=3 head=sha333", w_miss.stdout)
            # Deduplicated on repeat
            self.assertNotIn("WATCH_VM_ANCHOR_MISSING", run(base_rec_flags, self.base).stdout)

            # Write drifted rev anchor
            anchor_file = os.path.join(anchor_dir, "DOT-R", "anchor.json")
            pathlib.Path(anchor_file).write_text(json.dumps({"schema": 1, "jobs": {"vm-job-1": {"phase": "ACTIVE", "rev": 2, "head": "sha222"}}}), encoding="utf-8")
            w_drift = run(base_rec_flags, self.base)
            self.assertIn("WATCH_VM_ANCHOR_DRIFT DOT-R vm-job-1 ledger_rev=3 anchor_rev=2", w_drift.stdout)

            # Sync matching anchor -> clears WATCH_VM_ANCHOR_* and prunes st["vm"] key
            pathlib.Path(anchor_file).write_text(json.dumps({"schema": 1, "jobs": {"vm-job-1": {"phase": "ACTIVE", "rev": 3, "head": "sha333"}}}), encoding="utf-8")
            w_sync = run(base_rec_flags, self.base)
            self.assertNotIn("WATCH_VM_ANCHOR_", w_sync.stdout)
            st_vm = d.load_json(os.path.join(self.base, "watch", "state.json"))["vm"]
            self.assertNotIn("anchor:DOT-R/vm-job-1", st_vm)

            # WATCH_VM_UNREGISTERED triggers for 'Dots VM (...)' host alias when ledger has no active job
            d.append_line(os.path.join(self.base, "live", "DOT-R", "vm-alias-worker.jsonl"), {
                "t": d.iso_after(-60), "agent": "vm-alias-worker", "role": "worker", "model": "m",
                "project": "rproj", "task": "vm-tk", "state": "start", "host": "Dots VM (alias test)",
                "note": "n", "evidence": "ok",
            })
            pathlib.Path(jobs_p).write_text(json.dumps({}), encoding="utf-8")
            w_alias = run(base_rec_flags, self.base)
            self.assertIn("WATCH_VM_UNREGISTERED DOT-R vm-alias-worker", w_alias.stdout)
            # Also support recovery.py inspect() returning "revision" key (watchdog-v1 schema)
            pathlib.Path(jobs_p).write_text(json.dumps({"vm-job-rev": {"phase": "ACTIVE", "revision": 5, "head": "sha555"}}), encoding="utf-8")
            w_rev_alias = run(base_rec_flags, self.base)
            self.assertIn("WATCH_VM_ANCHOR_MISSING DOT-R vm-job-rev rev=5 head=sha555", w_rev_alias.stdout)
            pathlib.Path(jobs_p).write_text(json.dumps({"vm-job-1": {"phase": "ACTIVE", "rev": 3, "head": "sha333"}}), encoding="utf-8")

            # Symlinked anchor_dir and symlinked/hardlinked JSON files inside anchor_dir are rejected
            sym_anc = os.path.join(outer, "sym_anc")
            os.symlink(anchor_dir, sym_anc)
            w_sym_anc = run([
                "watch", "--dot", "DOT-R",
                "--recovery-script", rec_script, "--recovery-sha256", rec_sha,
                "--ledger", f"DOT-R={rec_dir}", "--anchor-dir", f"DOT-R={sym_anc}",
            ], self.base)
            self.assertIn("WATCH_ERROR recovery DOT-R anchor_dir symlink rejected", w_sym_anc.stdout)

            # Hardlink / symlink JSON inside anchor_dir must be ignored so anchor stays MISSING
            target_outside = os.path.join(outer, "outside.json")
            pathlib.Path(target_outside).write_text(json.dumps({"schema": 1, "jobs": {"vm-job-2": {"phase": "ACTIVE", "rev": 1, "head": "h1"}}}), encoding="utf-8")
            hl_anchor = os.path.join(anchor_dir, "DOT-R", "hl.json")
            os.link(target_outside, hl_anchor)
            pathlib.Path(jobs_p).write_text(json.dumps({"vm-job-2": {"phase": "ACTIVE", "rev": 1, "head": "h1"}}), encoding="utf-8")
            w_hl = run(base_rec_flags, self.base)
            self.assertIn("WATCH_VM_ANCHOR_MISSING DOT-R vm-job-2", w_hl.stdout)
            os.unlink(hl_anchor)

        # 4) Fresh roster keep-full surfaces unlisted recently-done live workers in empty_lanes (capped at total)
        self.make_dot("DOT-K")
        d.write_atomic(os.path.join(self.base, "live", "DOT-K", "roster.json"), json.dumps({
            "coordinator": "coord-k",
            "updated_at": d.iso_after(-5 * 60),
            "slots_total": 2,
            "slots_unassigned": 0,
            "actors": [{"agent": "coord-k", "role": "coordinator", "occupies_slot": True, "slot_state": "working"}],
        }) + "\n")
        for u in ("unlisted-1", "unlisted-2", "unlisted-3"):
            d.append_line(os.path.join(self.base, "live", "DOT-K", f"{u}.jsonl"), {
                "t": d.iso_after(-20 * 60), "agent": u, "role": "worker", "model": "m",
                "project": "rproj", "task": "tk", "state": "done", "host": "local", "note": "n", "evidence": "ok",
            })
        d.append_line(os.path.join(self.base, "live", "DOT-K", "too-young.jsonl"), {
            "t": d.iso_after(-2 * 60), "agent": "too-young", "role": "worker", "model": "m",
            "project": "rproj", "task": "tk", "state": "done", "host": "local", "note": "n", "evidence": "ok",
        })
        kf_flags = ["watch", "--dot", "DOT-K", "--keep-full", "DOT-K", "--fill-after-min", "10", "--fill-cmd", '["true"]']
        w_grace = run(kf_flags, self.base)
        self.assertIn("WATCH_SKIP DOT-K reason=fill_grace", w_grace.stdout)
        st_k_path = os.path.join(self.base, "watch", "state.json")
        st_k = d.load_json(st_k_path)
        st_k["capacity"]["DOT-K"]["since"] = d.iso_after(-20 * 60)
        d.write_atomic(st_k_path, json.dumps(st_k) + "\n")
        w_kf = run(kf_flags, self.base)
        self.assertEqual(w_kf.returncode, 0, w_kf.stderr)
        self.assertIn("WATCH_UNDERFILLED DOT-K free=2 total=2", w_kf.stdout)
        self.assertIn("empty_lanes=unlisted-1,unlisted-2,unlisted-3", w_kf.stdout)
        self.assertNotIn("too-young", w_kf.stdout)

        # 5) watch --dot filters cross-dot owed mail AND preserves cross-dot WATCH_RESOLVED records in shared state.json
        self.make_dot("DOT-OTHER")
        d.append_line(os.path.join(self.base, "live", "DOT-OTHER", "other-ag.jsonl"), {
            "t": d.iso_after(-120 * 60), "agent": "other-ag", "role": "worker", "model": "m",
            "project": "rproj", "task": "other-tk", "state": "done", "host": "local", "note": "n", "evidence": "ok",
        })
        other_mid = run(["send", "rproj", "other-ag", "task", "T-OTHER"], self.base, stdin="Other dot mail\n").stdout.split()[0]
        # Seed shared watch/state.json with other-ag mail (with and without explicit "dot") BEFORE scoped watch --dot DOT-R
        w_other_first = run(["watch", "--dot", "DOT-OTHER", "--wake-cmd", '["true"]', "--after-min", "0"], self.base)
        self.assertIn(f"WATCH_WAKE rproj other-ag {other_mid}", w_other_first.stdout)
        w_st_p = os.path.join(self.base, "watch", "state.json")
        w_st_doc = d.load_json(w_st_p)
        legacy_mid = "m-20260101T000000Z-leg1"
        w_st_doc["messages"][legacy_mid] = {"project": "rproj", "agent": "other-ag", "seen_t": d.iso_after(-120)}
        d.write_atomic(w_st_p, json.dumps(w_st_doc, indent=1) + "\n")

        w_scoped = run(["watch", "--dot", "DOT-R", "--wake-cmd", '["true"]', "--after-min", "0"], self.base)
        self.assertEqual(w_scoped.returncode, 0, w_scoped.stderr)
        self.assertNotIn("other-ag", w_scoped.stdout)
        w_st_after = d.load_json(w_st_p)
        self.assertIn(other_mid, w_st_after["messages"])
        self.assertIn(legacy_mid, w_st_after["messages"])

        # 6) prompt --wgpt-connector stays strictly < 4000 chars and includes Astra v2 / Mode 1 autonomy
        pr_res = run(["prompt", "--wgpt-connector", "--json"], self.base)
        self.assertEqual(pr_res.returncode, 0, pr_res.stderr)
        pr_doc = json.loads(pr_res.stdout)
        self.assertLessEqual(pr_doc["chars"], 3800)
        self.assertLess(pr_doc["chars"], 4000)
        self.assertIn("93982d9f", pr_doc["text"])
        self.assertIn("separate GO", pr_doc["text"])


class UnattendedLoopTests(Base):
    """A loop keeps running, or names the one action a person must take, through bad files, profile
    changes and an open circuit (owner request #294)."""

    def seed_track(self, track="t", *extra):
        init = run(["loop", "init", "DOT-A", track, "--project", "proj", "--objective", "keep going", *extra], self.base)
        self.assertEqual(init.returncode, 0, init.stderr)
        for title in ("first", "second"):
            enq = run(["loop", "enqueue", "DOT-A", track, "--title", title, "--brief", f"brief of {title}"], self.base)
            self.assertEqual(enq.returncode, 0, enq.stderr)
        return os.path.join(self.base, "loops", "DOT-A", f"{track}.state.json")

    def test_an_unreadable_loop_state_is_kept_aside_and_no_writer_replaces_it(self):
        spath = self.seed_track()
        good = pathlib.Path(spath).read_bytes()
        bad = good[: len(good) // 2]   # a torn write: the queue is in there, the JSON is not whole
        pathlib.Path(spath).write_bytes(bad)

        enq = run(["loop", "enqueue", "DOT-A", "t", "--title", "third"], self.base)
        self.assertEqual(enq.returncode, 2, enq.stdout)
        self.assertIn("LOOP_STATE_UNREADABLE DOT-A/t", enq.stderr)
        kept = glob.glob(spath + ".unreadable-*")
        self.assertEqual(len(kept), 1)
        self.assertEqual(pathlib.Path(kept[0]).read_bytes(), bad)
        self.assertIn(kept[0], enq.stderr)
        self.assertFalse(os.path.exists(spath))

        # neither a later claim nor a re-run of loop init (the pilot re-seeds tracks) starts it empty
        for args in (["loop", "claim", "DOT-A", "t", "--agent", "w1"],
                     ["loop", "init", "DOT-A", "t", "--project", "proj", "--objective", "keep going"]):
            res = run(args, self.base)
            self.assertEqual(res.returncode, 2, res.stdout)
            self.assertIn("LOOP_STATE_UNREADABLE DOT-A/t", res.stderr)
            self.assertFalse(os.path.exists(spath))

        status = json.loads(run(["loop", "status", "DOT-A", "--json"], self.base).stdout)
        self.assertTrue(status["tracks"][0]["state_error"])
        watch = run(["watch", "--dot", "DOT-A", "--keep-full", "DOT-A"], self.base)
        self.assertIn("WATCH_ERROR loop DOT-A t state", watch.stdout)
        self.assertIn(kept[0], watch.stdout)

        # the action the line names restores the same queue
        os.unlink(kept[0])
        pathlib.Path(spath).write_bytes(good)
        claim = run(["loop", "claim", "DOT-A", "t", "--agent", "w1"], self.base)
        self.assertEqual(claim.returncode, 0, claim.stderr)
        self.assertIn('title="first"', claim.stdout)
        self.assertEqual(len(d.load_json(spath)["queue"]), 1)

    def test_a_loop_state_past_one_mebibyte_keeps_its_history(self):
        spath = self.seed_track("t", "--max-items", "0")
        st = json.loads(pathlib.Path(spath).read_text(encoding="utf-8"))
        st["done"] = [{"id": f"l-20260101T000000Z-{i:04x}", "key": f"k{i}", "title": f"done {i}",
                       "summary": "x" * 2000} for i in range(600)]
        pathlib.Path(spath).write_text(json.dumps(st), encoding="utf-8")
        self.assertGreater(os.path.getsize(spath), d.MAX_JSON_BYTES)

        enq = run(["loop", "enqueue", "DOT-A", "t", "--title", "third"], self.base)
        self.assertEqual(enq.returncode, 0, enq.stderr)
        after = json.loads(pathlib.Path(spath).read_text(encoding="utf-8"))
        self.assertEqual(len(after["done"]), 600)
        self.assertEqual([it["title"] for it in after["queue"]], ["first", "second", "third"])

    def test_a_live_log_past_the_read_cap_still_shows_its_newest_line(self):
        live = os.path.join(self.base, "live", "DOT-A", "w1.jsonl")
        rec = {"agent": "w1", "role": "worker", "model": "m", "project": "proj", "host": "local",
               "note": "n" * 200, "evidence": "rev/x"}
        with open(live, "w", encoding="utf-8") as fh:
            for i in range(200):
                fh.write(json.dumps(dict(rec, t=d.iso_after(-3600 + i), task=f"task {i}", state="step")) + "\n")
            fh.write(json.dumps(dict(rec, t=d.now(), task="newest", state="blocked")) + "\n")
        with mock.patch.object(d, "MAX_JSONL_BYTES", 4096):
            self.assertGreater(os.path.getsize(live), d.MAX_JSONL_BYTES)
            rows, _errors, _slots = d.board_rows(["DOT-A"])
        row = next(r for r in rows if r["agent"] == "w1")
        self.assertEqual(row["task"], "newest")
        self.assertEqual(row["state"], "blocked")
        self.assertNotIn("NO-LIVE", row["flags"])

    def test_a_changed_astra_profile_reaches_the_agent_at_its_next_command_and_acks_in_loop_state(self):
        spath = self.seed_track("t")
        claim = run(["loop", "claim", "DOT-A", "t", "--agent", "agent-1"], self.base)
        self.assertEqual(claim.returncode, 0, claim.stderr)
        item = re.search(r"LOOP_CLAIMED (\S+)", claim.stdout).group(1)
        current = json.loads(run(["loop", "status", "DOT-A", "--json"], self.base).stdout)["tracks"][0]["astra_profile_sha"]
        old = "ab" * 32

        def released():
            """What a release or a new pin leaves behind: the state still records the old profile."""
            st = d.load_json(spath)
            st["agent_profile_seen"]["agent-1"] = old
            st["agent_profile_acked"]["agent-1"] = old
            d.write_atomic(spath, json.dumps(st) + "\n")

        self.send(text="go")
        cases = {
            "tick": lambda: self.tick(state="step"),
            "wait": lambda: run(["wait", "DOT-A", "agent-1", "--timeout", "30"], self.base),
            "progress": lambda: run(["loop", "progress", "DOT-A", "t", "--agent", "agent-1", "--item", item,
                                     "--note", "half way", "--evidence", "rev/x"], self.base),
        }
        for name, command in cases.items():
            with self.subTest(command=name):
                released()
                res = command()
                self.assertEqual(res.returncode, 0, res.stderr)
                self.assertIn(f"ASTRA_PROFILE_CHANGED dot=DOT-A track=t agent=agent-1", res.stdout)
                self.assertIn("[ASTRA_HARNESS_PROFILE", res.stdout)
                self.assertIn(f"loop ack DOT-A t --agent agent-1 --profile-sha {current}", res.stdout)
                st = d.load_json(spath)
                self.assertEqual(st["agent_profile_seen"]["agent-1"], current)
                self.assertEqual(st["agent_profile_acked"]["agent-1"], old)
                again = self.tick(state="step")
                self.assertNotIn("ASTRA_PROFILE_CHANGED", again.stdout)

        ack = run(["loop", "ack", "DOT-A", "t", "--agent", "agent-1", "--profile-sha", current], self.base)
        self.assertEqual(ack.returncode, 0, ack.stderr)
        self.assertEqual(d.load_json(spath)["agent_profile_acked"]["agent-1"], current)
        mem = d.load_json(os.path.join(self.base, "memory", "DOT-A", "agent-1.json"))
        self.assertEqual(set(mem), MEMORY_KEYS)

    def test_a_circuit_open_track_is_reported_once_per_opening_through_notify_and_on_the_board(self):
        init = run(["loop", "init", "DOT-A", "t", "--project", "proj", "--objective", "keep going",
                    "--continuous", "--max-consecutive-blocks", "1"], self.base)
        self.assertEqual(init.returncode, 0, init.stderr)
        notified = os.path.join(self.base, "notified.log")
        notify = [sys.executable, "-c",
                  "import pathlib, sys; pathlib.Path(sys.argv[1]).open('a').write(' '.join(sys.argv[2:]) + chr(10))",
                  notified, "{dot}", "{track}", "{why}", "{project}"]

        def open_circuit(title):
            self.assertEqual(run(["loop", "enqueue", "DOT-A", "t", "--title", title], self.base).returncode, 0)
            claim = run(["loop", "claim", "DOT-A", "t", "--agent", "w1"], self.base)
            item = re.search(r"LOOP_CLAIMED (\S+)", claim.stdout).group(1)
            blk = run(["loop", "block", "DOT-A", "t", "--agent", "w1", "--item", item, "--hard-stop",
                       "--reason", "needs the owner's production credentials"], self.base)
            self.assertEqual(blk.returncode, 0, blk.stderr)
            self.assertEqual(run(["loop", "claim", "DOT-A", "t", "--agent", "w1"], self.base).returncode, 3)

        def watch():
            return run(["watch", "--dot", "DOT-A", "--notify-cmd", json.dumps(notify)], self.base).stdout

        def notices():
            return read(notified).splitlines() if os.path.exists(notified) else []

        open_circuit("first")
        first = watch()
        self.assertIn("WATCH_LOOP_CIRCUIT_OPEN DOT-A t notify=0", first)
        self.assertIn("loop resume DOT-A t", first)
        self.assertEqual(notices(), ["DOT-A t LOOP_CIRCUIT_OPEN proj"])
        self.assertNotIn("WATCH_LOOP_CIRCUIT_OPEN", watch())
        self.assertEqual(len(notices()), 1)

        board = run(["board", "DOT-A"], self.base)
        self.assertIn("loop t circuit open after 1 consecutive blocks", board.stdout)
        self.assertIn("loop resume DOT-A t", board.stdout)

        self.assertEqual(run(["loop", "resume", "DOT-A", "t"], self.base).returncode, 0)
        self.assertNotIn("WATCH_LOOP_CIRCUIT_OPEN", watch())
        self.assertNotIn("circuit open", run(["board", "DOT-A"], self.base).stdout)
        open_circuit("second")
        self.assertIn("WATCH_LOOP_CIRCUIT_OPEN DOT-A t", watch())
        self.assertEqual(len(notices()), 2)

    def test_a_held_loop_state_reaches_the_notify_command_once_per_occurrence(self):
        spath = self.seed_track()
        good = pathlib.Path(spath).read_bytes()
        notified = os.path.join(self.base, "notified.log")
        notify = [sys.executable, "-c",
                  "import pathlib, sys; pathlib.Path(sys.argv[1]).open('a').write(' '.join(sys.argv[2:]) + chr(10))",
                  notified, "{dot}", "{track}", "{why}", "{project}", "{task}"]

        def watch():
            return run(["watch", "--dot", "DOT-A", "--notify-cmd", json.dumps(notify)], self.base).stdout

        def notices():
            return read(notified).splitlines() if os.path.exists(notified) else []

        def hold():
            pathlib.Path(spath).write_bytes(good[: len(good) // 2])
            self.assertEqual(run(["loop", "enqueue", "DOT-A", "t", "--title", "x"], self.base).returncode, 2)
            [kept] = glob.glob(spath + ".unreadable-*")
            return kept

        kept = hold()
        first = watch()
        self.assertIn("WATCH_LOOP_STATE_UNREADABLE DOT-A t notify=0", first)
        self.assertIn(f"repair {kept} and move it back to {spath}", first)
        [line] = notices()
        self.assertTrue(line.startswith("DOT-A t LOOP_STATE_UNREADABLE proj repair "), line)
        self.assertNotIn("WATCH_LOOP_STATE_UNREADABLE", watch())
        self.assertEqual(len(notices()), 1)

        # repaired: the record goes, so a later occurrence rings again
        os.unlink(kept)
        pathlib.Path(spath).write_bytes(good)
        self.assertNotIn("WATCH_LOOP_STATE_UNREADABLE", watch())
        os.rename(spath, spath + ".unreadable-20991231T000000Z")
        self.assertIn("WATCH_LOOP_STATE_UNREADABLE DOT-A t", watch())
        self.assertEqual(len(notices()), 2)

    def test_one_tear_rings_once_when_a_writer_keeps_it_aside_after_watch_saw_it(self):
        spath = self.seed_track()
        good = pathlib.Path(spath).read_bytes()
        target = os.path.join(self.base, "notified.log")
        notify = [sys.executable, "-c",
                  "import pathlib, sys; pathlib.Path(sys.argv[1]).open('a').write(' '.join(sys.argv[2:]) + chr(10))",
                  target, "{why}", "{track}", "{task}"]

        def watch():
            return run(["watch", "--dot", "DOT-A", "--notify-cmd", json.dumps(notify)], self.base).stdout

        def notices():
            return read(target).splitlines() if os.path.exists(target) else []

        pathlib.Path(spath).write_bytes(good[: len(good) // 2])
        self.assertIn("WATCH_LOOP_STATE_UNREADABLE DOT-A t notify=0", watch())
        [first] = notices()
        # the action holds after the writer below moves the file, not only while it is in place
        self.assertIn("t.state.json.unreadable-", first)

        self.assertEqual(run(["loop", "enqueue", "DOT-A", "t", "--title", "x"], self.base).returncode, 2)
        [kept] = glob.glob(spath + ".unreadable-*")
        self.assertNotIn("WATCH_LOOP_STATE_UNREADABLE", watch())
        self.assertEqual(len(notices()), 1)

        # a separate tear after the state read again is a new occurrence
        os.unlink(kept)
        pathlib.Path(spath).write_bytes(good)
        self.assertNotIn("WATCH_LOOP_STATE_UNREADABLE", watch())
        pathlib.Path(spath).write_bytes(good[: len(good) // 3])
        self.assertIn("WATCH_LOOP_STATE_UNREADABLE DOT-A t", watch())
        self.assertEqual(len(notices()), 2)

    def test_a_handoff_into_a_kept_aside_target_names_the_target_and_the_action(self):
        tpath = self.seed_track("b")
        init = run(["loop", "init", "DOT-A", "a", "--project", "proj", "--objective", "feed b",
                    "--feeds-to", "b"], self.base)
        self.assertEqual(init.returncode, 0, init.stderr)
        self.assertEqual(run(["loop", "enqueue", "DOT-A", "a", "--title", "make it"], self.base).returncode, 0)
        item = re.search(r"item_id=(l-\S+)", run(["loop", "claim", "DOT-A", "a", "--agent", "w1"], self.base).stdout).group(1)
        kept = tpath + ".unreadable-20991231T000000Z"
        os.rename(tpath, kept)
        done = run(["loop", "complete", "DOT-A", "a", "--agent", "w1", "--item", item, "--summary", "Done",
                    "--evidence", "sha1"], self.base)
        self.assertEqual(done.returncode, 0, done.stderr)
        [line] = [x for x in done.stdout.splitlines() if x.startswith("LOOP_HANDOFF_SKIP")]
        self.assertIn("a -> b reason=target_state_unreadable", line)
        self.assertIn(f"repair {kept} and move it back to {tpath}", line)
        self.assertIn("loop enqueue DOT-A b --title '[a] make it'", line)


# An Aside CLI stand-in: each profile's dot, its custom instructions and its usage page text live in a JSON file,
# and it answers the read, write, usage and doorbell requests dots.py sends the page (the `const REQ = {...};` first
# line). A doorbell's page answer is the profile's "doorbell" entry; each doorbell that reaches the dot's page is
# listed in "rang".
FAKE_ASIDE = r'''
import json, os, re, sys
path = os.environ["FAKE_ASIDE_STATE"]
with open(path, encoding="utf-8") as fh:
    st = json.load(fh)
args = sys.argv[1:]
if args[:2] == ["host", "profiles"]:
    # Listing profiles is a call too: a dot that must not be touched shows none at all.
    st["calls"].append(["-", "profiles"])
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(st, fh)
    print(json.dumps({"host": "local", "profiles": [
        {"profileId": pid, "label": pid[:4], "connected": p["connected"]} for pid, p in st["profiles"].items()]}))
    sys.exit(0)
pid = args[args.index("--profile") + 1]
prof = st["profiles"].get(pid)
script = sys.stdin.read()
if not prof or not prof["connected"]:
    print('Error: Aside Browser profile "%s" is not connected to the daemon.' % pid, file=sys.stderr)
    sys.exit(1)
req = json.loads(re.match(r"const REQ = (.*);\n", script).group(1))
st["calls"].append([pid, req["op"]])
if req["op"] == "usage":
    out = {"op": "usage", "dot": "match" if prof["dot"] == req["dot_id"] else "other"}
    if out["dot"] == "match":
        out.update(path=prof.get("usage_path", "/settings/usage"), lines=prof.get("usage", []))
elif req["op"] == "doorbell":
    out = {"op": "doorbell", "dot": "match" if prof["dot"] == req["dot_id"] else "other", "status": "none"}
    if out["dot"] == "match":
        st.setdefault("rang", []).append({"profile": pid, "id": req["id"], "text": req["text"], "check": req["check"]})
        out.update(prof.get("doorbell", {"status": "ready" if req["check"] else "sent"}))
elif req["op"] == "read":
    out = {"op": "read", "dot": "match" if prof["dot"] == req["dot_id"] else "other"}
    if out["dot"] == "match":
        out.update(text=prof["text"], maxlength=prof.get("maxlength", -1))
        prof["text"] += prof.get("edit_after_read", "")
        # The browser profile is signed in to another account by the time the write runs.
        prof["dot"] = prof.get("account_after_read", prof["dot"])
        # A command run while the read is done and before any write: what a person does at that moment.
        hook = prof.pop("run_after_read", None)
        if hook:
            import subprocess
            p = subprocess.run(hook, capture_output=True, text=True, stdin=subprocess.DEVNULL)
            st["after_read"] = {"rc": p.returncode, "out": p.stdout + p.stderr}
elif "dot_id" in req and prof["dot"] != req["dot_id"]:
    out = {"op": "write", "status": "owner"}
elif prof["text"] != req["expect"]:
    out = {"op": "write", "status": "changed"}
else:
    if prof.pop("hold_at_write", False):
        # dots.py is at its write: tell the test, wait for its word, and answer whether dots.json now keeps a dot
        # off, the setting this write lands on.
        import socket
        with socket.create_connection(("127.0.0.1", int(os.environ["RACE_PORT"])), timeout=60) as s:
            s.sendall(b"write\n")
            s.recv(16)
            with open(os.path.join(os.environ["DOTS_OPS_BASE"], "dots.json"), encoding="utf-8") as fh:
                off = any(x.get("dot_rules") is False for x in json.load(fh)["dots"])
            s.sendall(b"off" if off else b"on")
    prof["text"] = req["text"]
    out = {"op": "write", "status": "saved", "readback": prof["text"]}
with open(path, "w", encoding="utf-8") as fh:
    json.dump(st, fh)
print("a line the page printed", flush=True)
# Raw UTF-8 like JSON.stringify, which leaves U+2028, U+2029 and U+0085 unescaped.
sys.stdout.buffer.write(("DOT_RULES_RESULT " + json.dumps(out, ensure_ascii=False) + "\n").encode("utf-8"))
'''
DOT_UUID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
DOT_LINK = f"https://chatgpt.com/dots/{DOT_UUID}~0123456789abcdef0123456789abcdef"
OTHER_UUID = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
PROFILE_A = "11111111-1111-4111-8111-111111111111"   # signed in to DOT-A's account
PROFILE_B = "22222222-2222-4222-8222-222222222222"   # signed in to another account


def fake_aside(folder, profiles):
    """Write the stand-in and its state; return the env that points dots.py at it and keeps backups in `folder`."""
    script = os.path.join(folder, "aside")
    with open(script, "w", encoding="utf-8") as fh:
        fh.write(f"#!{sys.executable}\n" + FAKE_ASIDE)
    os.chmod(script, 0o755)
    state = os.path.join(folder, "aside-state.json")
    with open(state, "w", encoding="utf-8") as fh:
        json.dump({"profiles": profiles, "calls": []}, fh)
    return {"DOTS_ASIDE": script, "FAKE_ASIDE_STATE": state, "DOTS_DOT_RULES_DIR": os.path.join(folder, "backups")}


def aside_state(env):
    with open(env["FAKE_ASIDE_STATE"], encoding="utf-8") as fh:
        return json.load(fh)


# An older dots.py as a launcher (an update, the pilot's doctor) may start it: it knows neither "dot_rules": false nor
# the dots.json lock. Once it has read the dot's instructions it tells the test, waits for the word to write, and
# answers whether dots.json then keeps a dot off: the setting it would write on.
OLD_DOTS_PY = r'''
import json, os, socket, sys
with socket.create_connection(("127.0.0.1", int(os.environ["RACE_PORT"])), timeout=60) as s:
    s.sendall(b"read\n")
    s.recv(16)
    with open(os.path.join(os.environ["DOTS_OPS_BASE"], "dots.json"), encoding="utf-8") as fh:
        off = any(x.get("dot_rules") is False for x in json.load(fh)["dots"])
    s.sendall(b"off" if off else b"on")
res = {"dot": "DOT-A", "state": "unchanged", "pin": "p", "sha": "s"}
print(json.dumps({"v": 1, "dots": [res]}) if "--json" in sys.argv else "DOT_RULES DOT-A unchanged pin=p sha=s")
'''


def race_init_off(launch, base, env):
    """Run `launch()` in a thread: a launcher whose writer (OLD_DOTS_PY, or the fake Aside with hold_at_write) stops
    before its write and connects to $RACE_PORT. Then start `init --dot-rules DOT-A=off`, wait until it prints a
    LOCK_WAIT line or ends, and let the writer go on. Returns (init waited for the lock, "on"/"off" in dots.json as
    the writer goes on, init's exit code, init's stderr)."""
    err, lines = queue.Queue(), []
    with socket.create_server(("127.0.0.1", 0)) as srv, \
            mock.patch.dict(os.environ, {"RACE_PORT": str(srv.getsockname()[1])}):
        srv.settimeout(60)
        launcher = threading.Thread(target=launch)
        launcher.start()
        try:
            conn, _ = srv.accept()
            with conn:
                conn.settimeout(60)
                conn.recv(16)
                init = subprocess.Popen(
                    [sys.executable, SCRIPT, "init", "--yes", "--base", base, "--dot", "DOT-A", "--dot-rules", "DOT-A=off"],
                    env=dict(os.environ, DOTS_OPS_BASE=base, PYTHONDONTWRITEBYTECODE="1", DOTS_AUTO_UPDATE="0", **env),
                    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)

                def pump():
                    with init.stderr:
                        for line in init.stderr:
                            lines.append(line)
                            err.put(line)
                    err.put(None)

                pumper = threading.Thread(target=pump, daemon=True)
                pumper.start()
                while True:
                    line = err.get(timeout=60)
                    if line is None or line.startswith("LOCK_WAIT "):
                        waited = line is not None
                        break
                conn.sendall(b"go")
                at_write = conn.recv(16).decode()
        finally:
            launcher.join(60)
    rc = init.wait(timeout=60)
    pumper.join(60)
    return waited, at_write, rc, "".join(lines)


class DotRulesTests(unittest.TestCase):
    """`dots.py dot-rules` and the install that runs it keep the owner's assignment rule in each dot's own custom
    instructions: added once, replaced in place when the rule changes, nothing else touched, one line when a
    person has to act."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = tmp.name
        self.base = os.path.join(self.tmp, "ops")
        self.block = d.dot_rules_block()["text"]

    def aside(self, profiles):
        self.env = fake_aside(self.tmp, profiles)

    def config(self, **dot):
        os.makedirs(self.base, exist_ok=True)
        with open(os.path.join(self.base, "dots.json"), "w", encoding="utf-8") as fh:
            json.dump({"v": 1, "dots": [{"id": "DOT-A", **dot}]}, fh)

    def install(self, *extra):
        return run(["init", "--yes", "--base", self.base, "--dot", "DOT-A", *extra], self.base, env=self.env, timeout=60)

    def dot_rules(self, *extra):
        return run(["dot-rules", *extra], self.base, env=self.env, timeout=60)

    def text(self, profile=PROFILE_A):
        return aside_state(self.env)["profiles"][profile]["text"]

    def writes(self):
        return [c for c in aside_state(self.env)["calls"] if c[1] == "write"]

    def test_install_adds_the_block_keeps_the_owner_text_and_a_rerun_changes_nothing(self):
        own = "Draft replies; ask before sending.\n"
        self.aside({PROFILE_B: {"connected": True, "dot": OTHER_UUID, "text": "B's own"},
                    PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": own}})
        res = self.install("--dot-url", f"DOT-A={DOT_LINK}")
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        [line] = [ln for ln in res.stdout.splitlines() if ln.startswith("DOT_RULES DOT-A ")]
        self.assertTrue(line.startswith("DOT_RULES DOT-A added "), line)
        self.assertEqual(self.text(), own + "\n" + self.block + "\n")
        self.assertEqual(self.text(PROFILE_B), "B's own")
        backup = re.search(r" backup=(\S+)", line).group(1)
        self.assertEqual(read(backup), own)
        self.assertEqual(os.stat(backup).st_mode & 0o777, 0o600)
        rerun = self.dot_rules()
        self.assertEqual(rerun.returncode, 0, rerun.stdout + rerun.stderr)
        self.assertTrue(rerun.stdout.startswith("DOT_RULES DOT-A unchanged "), rerun.stdout)
        self.assertEqual(len(self.writes()), 1)
        self.assertEqual(self.text(), own + "\n" + self.block + "\n")

    def test_an_older_block_is_replaced_in_place(self):
        old = (self.block.replace(f"sha={d.dot_rules_block()['sha256']}", "sha=0000000000000000")
               .replace(d.DOT_ASSIGNMENT_RULE, "Old rule: only report a missing worker."))
        self.aside({PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": "above\n" + old + "\nbelow\n"}})
        res = self.install("--dot-url", f"DOT-A={DOT_LINK}", "--aside-profile", f"DOT-A={PROFILE_A}")
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertIn("DOT_RULES DOT-A updated ", res.stdout)
        self.assertEqual(self.text(), "above\n" + self.block + "\nbelow\n")

    def test_check_reports_a_missing_block_and_writes_nothing(self):
        self.aside({PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": "x"}})
        self.config(url=DOT_LINK)
        res = self.dot_rules("--check", "--json")
        self.assertEqual(res.returncode, 1, res.stdout + res.stderr)
        self.assertEqual(json.loads(res.stdout)["dots"][0]["state"], "missing")
        self.assertEqual((self.writes(), self.text()), ([], "x"))

    def test_a_dot_it_cannot_reach_gets_one_line_with_one_action_and_nothing_written(self):
        cases = [
            ("no_link", {}, {PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": "x"}}, {}),
            ("no_aside", {"url": DOT_LINK}, {PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": "x"}},
             {"DOTS_ASIDE": os.path.join(self.tmp, "no-such-aside")}),
            ("not_connected", {"url": DOT_LINK, "aside_profile": PROFILE_A},
             {PROFILE_A: {"connected": False, "dot": DOT_UUID, "text": "x"}}, {}),
            ("no_owner", {"url": DOT_LINK}, {PROFILE_B: {"connected": True, "dot": OTHER_UUID, "text": "x"}}, {}),
            ("write", {"url": DOT_LINK},
             {PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": "x", "edit_after_read": " (edited)"}}, {}),
        ]
        for code, dot, profiles, env in cases:
            with self.subTest(code=code):
                self.aside(profiles)
                self.env.update(env)
                self.config(**dot)
                res = self.dot_rules()
                self.assertEqual(res.returncode, 1, res.stdout + res.stderr)
                [line] = res.stdout.splitlines()
                self.assertTrue(line.startswith("DOT_RULES DOT-A action: "), line)
                self.assertEqual(json.loads(self.dot_rules("--json").stdout)["dots"][0]["code"], code)
                if code != "write":
                    self.assertEqual(self.writes(), [])
                state = aside_state(self.env)["profiles"]
                self.assertTrue(all(d.DOT_RULES_BEGIN not in p["text"] for p in state.values()), state)

    def test_instructions_with_unicode_line_separators_sync(self):
        own = "one\u2028two\u2029three\u0085four"
        self.aside({PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": own}})
        res = self.install("--dot-url", f"DOT-A={DOT_LINK}")
        self.assertIn("DOT_RULES DOT-A added ", res.stdout, res.stdout + res.stderr)
        self.assertEqual(self.text(), own + "\n\n" + self.block + "\n")

    def test_a_profile_that_changed_account_since_the_read_is_not_written(self):
        own = "Mine.\n"
        self.aside({PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": own, "account_after_read": OTHER_UUID}})
        self.config(url=DOT_LINK, aside_profile=PROFILE_A)
        res = self.dot_rules("--json")
        self.assertEqual(res.returncode, 1, res.stdout + res.stderr)
        self.assertEqual(json.loads(res.stdout)["dots"][0]["code"], "write")
        self.assertEqual(self.text(), own)

    def test_a_dot_set_off_is_never_read_or_written_until_set_on_again(self):
        own = "Mine; no rule block here.\n"
        self.aside({PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": own}})
        res = self.install("--dot-url", f"DOT-A={DOT_LINK}", "--dot-rules", "DOT-A=off")
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertIn("DOT_RULES DOT-A off", res.stdout)
        self.assertIs(json.loads(read(os.path.join(self.base, "dots.json")))["dots"][0]["dot_rules"], False)
        by_hand = self.dot_rules("--json")
        self.assertEqual(by_hand.returncode, 0, by_hand.stdout + by_hand.stderr)
        self.assertEqual(json.loads(by_hand.stdout)["dots"][0]["state"], "off")
        self.assertEqual((aside_state(self.env)["calls"], self.text()), ([], own))
        # Set on again, the next install adds the block once.
        on = self.install("--dot-rules", "DOT-A=on")
        self.assertIn("DOT_RULES DOT-A added ", on.stdout, on.stdout + on.stderr)
        self.assertEqual((len(self.writes()), self.text()), (1, own + "\n" + self.block + "\n"))

    def test_a_sync_under_way_when_the_dot_is_set_off_writes_nothing(self):
        own = "Mine; set off while dot-rules reads it.\n"
        self.config(url=DOT_LINK)
        self.aside({PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": own, "run_after_read": [
            sys.executable, SCRIPT, "init", "--yes", "--base", self.base, "--dot", "DOT-A", "--dot-rules", "DOT-A=off"]}})
        res = self.dot_rules("--json")
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        after = aside_state(self.env)["after_read"]
        self.assertEqual(after["rc"], 0, after["out"])
        self.assertIs(json.loads(read(os.path.join(self.base, "dots.json")))["dots"][0]["dot_rules"], False)
        self.assertEqual(json.loads(res.stdout)["dots"][0]["state"], "off")
        self.assertEqual((self.writes(), self.text()), ([], own))

    def test_another_id_linked_to_the_account_of_a_dot_set_off_is_off_too(self):
        own = "Mine.\n"
        self.aside({PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": own}})
        os.makedirs(self.base, exist_ok=True)
        with open(os.path.join(self.base, "dots.json"), "w", encoding="utf-8") as fh:
            json.dump({"v": 1, "dots": [{"id": "DOT-A", "url": DOT_LINK, "dot_rules": False},
                                        {"id": "DOT-B", "url": f"https://chatgpt.com/dots/{DOT_UUID}"}]}, fh)
        res = self.dot_rules("--dot", "DOT-B", "--json")
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertEqual(json.loads(res.stdout)["dots"][0]["state"], "off")
        self.assertEqual((aside_state(self.env)["calls"], self.text()), ([], own))

    def test_after_an_update_dots_set_off_are_decided_before_the_new_dots_py_runs(self):
        log = os.path.join(self.tmp, "child.log")
        child = os.path.join(self.tmp, "new_dots.py")
        with open(child, "w", encoding="utf-8") as fh:
            fh.write("import sys\n"
                     f"open({log!r}, 'a').write(' '.join(sys.argv[1:]) + '\\n')\n"
                     "print('DOT_RULES DOT-C unchanged pin=p sha=s')\n")
        os.makedirs(self.base, exist_ok=True)
        with open(os.path.join(self.base, "dots.json"), "w", encoding="utf-8") as fh:
            json.dump({"v": 1, "dots": [{"id": "DOT-A", "url": DOT_LINK, "dot_rules": False},
                                        {"id": "DOT-B", "url": f"https://chatgpt.com/dots/{DOT_UUID}"},
                                        {"id": "DOT-C", "url": f"https://chatgpt.com/dots/{OTHER_UUID}"}]}, fh)
        out = io.StringIO()
        d.dot_rules_after_install(self.base, out, updated_script=pathlib.Path(child), linked_only=True)
        self.assertEqual(read(log).splitlines(), ["dot-rules --dot DOT-C"])
        states = {ln.split()[1]: ln.split()[2].rstrip(":") for ln in out.getvalue().splitlines()}
        self.assertEqual(states, {"DOT-A": "off", "DOT-B": "off", "DOT-C": "unchanged"})

    def test_while_an_older_dots_py_from_an_update_runs_init_waits_to_set_a_dot_off(self):
        # [r2-4] The new dots.py an update installed may be older than the setting (a pinned or rolled-back copy):
        # it never checks dots.json again. The launcher holds the dots.json lock for its whole run.
        child = os.path.join(self.tmp, "old_dots.py")
        pathlib.Path(child).write_text(OLD_DOTS_PY, encoding="utf-8")
        self.config(url=DOT_LINK)
        out = io.StringIO()
        waited, at_write, rc, err = race_init_off(
            lambda: d.dot_rules_after_install(self.base, out, updated_script=pathlib.Path(child), linked_only=True),
            self.base, {"DOTS_DOT_RULES_DIR": os.path.join(self.tmp, "init-backups")})
        self.assertEqual((waited, at_write, rc), (True, "on", 0), err)
        self.assertEqual(out.getvalue(), "DOT_RULES DOT-A unchanged pin=p sha=s\n")
        self.assertIs(json.loads(read(os.path.join(self.base, "dots.json")))["dots"][0]["dot_rules"], False)

    def test_a_write_and_an_init_with_other_backup_folders_take_one_lock(self):
        # [r2-4] $DOTS_DOT_RULES_DIR names where backups go, not the lock: a sync with one value and an init with
        # another still exclude each other, so the write lands on the setting init has not changed yet.
        own = "Mine.\n"
        self.aside({PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": own, "hold_at_write": True}})
        self.config(url=DOT_LINK)
        res = {}
        waited, at_write, rc, err = race_init_off(
            lambda: res.update(p=self.dot_rules("--json")), self.base,
            {"DOTS_DOT_RULES_DIR": os.path.join(self.tmp, "init-backups")})
        self.assertEqual((waited, at_write, rc), (True, "on", 0), err)
        self.assertEqual(json.loads(res["p"].stdout)["dots"][0]["state"], "added", res["p"].stdout + res["p"].stderr)
        self.assertEqual(self.text(), own + "\n" + self.block + "\n")
        self.assertIs(json.loads(read(os.path.join(self.base, "dots.json")))["dots"][0]["dot_rules"], False)
        # Set off now: the next run reads and writes nothing.
        again = self.dot_rules("--json")
        self.assertEqual(json.loads(again.stdout)["dots"][0]["state"], "off")
        self.assertEqual(len(self.writes()), 1)

    def test_an_update_hands_its_lock_to_the_new_dots_py(self):
        # [r2-4] The child a launcher starts while it holds the lock must not wait for that lock itself.
        self.aside({PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": ""}})
        self.config(url=DOT_LINK)
        out = io.StringIO()
        with mock.patch.dict(os.environ, self.env):
            d.dot_rules_after_install(self.base, out, updated_script=pathlib.Path(SCRIPT), linked_only=True)
        self.assertTrue(out.getvalue().startswith("DOT_RULES DOT-A added "), out.getvalue())
        self.assertEqual(self.text(), self.block + "\n")

    def test_an_init_still_at_its_questions_keeps_a_dot_another_init_set_off(self):
        # [r2-5] An interactive init read dots.json before its questions; another init sets DOT-A off meanwhile.
        # Finishing the first one (it adds a project) keeps the off, and its own sync leaves DOT-A alone.
        own = "Mine.\n"
        self.aside({PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": own}})
        self.config(url=DOT_LINK)
        answers = [self.base, "2", "", "proj=proj-main", "", ""]
        asked, other = [], []

        def answer(prompt=""):
            if len(asked) == 3:   # its first project question: this init read dots.json before the first one
                other.append(run(["init", "--yes", "--base", self.base, "--dot", "DOT-A", "--dot-rules", "DOT-A=off"],
                                 self.base, env=self.env))
            asked.append(prompt)
            return answers[len(asked) - 1]

        out = io.StringIO()
        with mock.patch.dict(os.environ, dict(self.env, DOTS_AUTO_UPDATE="0")), \
                mock.patch("sys.stdin.isatty", return_value=True), \
                mock.patch("builtins.input", side_effect=answer), redirect_stdout(out):
            with self.assertRaises(SystemExit) as done:
                d.main(["init"])
        self.assertEqual((done.exception.code, other[0].returncode), (0, 0), other[0].stdout + other[0].stderr)
        cfg = json.loads(read(os.path.join(self.base, "dots.json")))
        self.assertIs(cfg["dots"][0].get("dot_rules"), False)
        self.assertEqual([p["id"] for p in cfg["projects"]], ["proj"])
        self.assertIn("DOT_RULES DOT-A off", out.getvalue())
        self.assertEqual((aside_state(self.env)["calls"], self.text()), ([], own))

    def test_a_bad_link_is_refused_before_anything_is_written(self):
        self.aside({})
        res = self.install("--dot-url", "DOT-A=https://example.com/dots/x")
        self.assertEqual(res.returncode, 2, res.stdout + res.stderr)
        self.assertFalse(os.path.exists(os.path.join(self.base, "dots.json")))


# The usage page's visible text, line by line, in the layout ChatGPT showed on 2026-12-05 (values made up).
USAGE_SPENT = ["Usage", "Track your usage and check your limits", "Plan limits",
               "Shared across Codex, Work, Workspace Agents, and ChatGPT for Excel. Chat conversations are not included.",
               "Weekly limit", "Resets in 5d 23h", "0% left", "Usage limit resets", "Available", "0",
               "Credits", "0 credits remaining", "Current balance"]


class DotUsageTests(unittest.TestCase):
    """`dots.py dot-usage` reads a dot's account usage page and says in one line whether the account's Codex/Work
    usage is used up: DOT_LIMIT with the reset and the action when a limit is used up and no credits are left,
    DOT_USAGE ok otherwise, DOT_USAGE unreadable with one action when the page cannot be read. It only reads."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = tmp.name
        self.base = os.path.join(self.tmp, "ops")
        os.makedirs(self.base)

    def setup(self, profiles, **dot):
        self.env = fake_aside(self.tmp, profiles)
        with open(os.path.join(self.base, "dots.json"), "w", encoding="utf-8") as fh:
            json.dump({"v": 1, "dots": [{"id": "DOT-A", **dot}]}, fh)

    def usage(self, *extra):
        return run(["dot-usage", *extra], self.base, env=self.env, timeout=60)

    def test_a_used_up_limit_is_one_line_with_its_reset_and_action_and_nothing_is_written(self):
        self.setup({PROFILE_B: {"connected": True, "dot": OTHER_UUID, "text": "B", "usage": ["99% left"]},
                    PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": "A", "usage": USAGE_SPENT}}, url=DOT_LINK)
        res = self.usage()
        self.assertEqual(res.returncode, 1, res.stdout + res.stderr)
        [line] = res.stdout.splitlines()
        self.assertRegex(line, r"^DOT_LIMIT DOT-A Codex/Work usage used up, resets in 5d 23h \(Weekly limit 0% left, 0 credits, read "
                               r"\d{4}-\d\d-\d\dT\d\d:\d\dZ\); action: wait for the reset or add credits at "
                               r"https://chatgpt\.com/settings/usage$")
        state = aside_state(self.env)
        self.assertEqual({op for _, op in state["calls"]}, {"profiles", "usage"})
        self.assertEqual([p["text"] for p in state["profiles"].values()], ["B", "A"])
        doc = json.loads(self.usage("--json").stdout)["dots"][0]
        self.assertEqual((doc["state"], doc["profile"], doc["credits"]), ("limit", PROFILE_A[:8], 0))
        self.assertEqual(doc["limits"], [{"name": "Weekly limit", "left": 0, "resets": "Resets in 5d 23h"}])

    def test_usage_left_or_credits_left_keep_the_dot_working(self):
        cases = [
            ("left", [ln.replace("0% left", "35% left") for ln in USAGE_SPENT], "Weekly limit 35% left, 0 credits"),
            ("credits", [ln.replace("0 credits remaining", "1,200 credits remaining") for ln in USAGE_SPENT],
             "Weekly limit 0% left, 1200 credits"),
            ("credits written short", [ln.replace("0 credits remaining", "1.2K credits left") for ln in USAGE_SPENT],
             "Weekly limit 0% left, 1200 credits"),
            ("credits below one", [ln.replace("0 credits remaining", "0.5 credits remaining") for ln in USAGE_SPENT],
             "Weekly limit 0% left, 0.5 credits"),
        ]
        for name, lines, shown in cases:
            with self.subTest(name):
                self.setup({PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": "A", "usage": lines}},
                           url=DOT_LINK, aside_profile=PROFILE_A)
                res = self.usage()
                self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
                self.assertRegex(res.stdout.strip(), rf"^DOT_USAGE DOT-A ok \({shown}, read [0-9T:Z-]+\)$")

    def test_a_page_it_cannot_read_gets_one_unreadable_line_with_one_action(self):
        a = {"connected": True, "dot": DOT_UUID, "text": "A", "usage": USAGE_SPENT}
        cases = [
            ("no_link", {}, {PROFILE_A: a}, {}),
            ("no_aside", {"url": DOT_LINK}, {PROFILE_A: a}, {"DOTS_ASIDE": os.path.join(self.tmp, "no-such-aside")}),
            ("no_owner", {"url": DOT_LINK}, {PROFILE_B: {"connected": True, "dot": OTHER_UUID, "text": "B"}}, {}),
            ("usage_page", {"url": DOT_LINK}, {PROFILE_A: {**a, "usage_path": "/auth/login"}}, {}),
            ("usage_layout", {"url": DOT_LINK}, {PROFILE_A: {**a, "usage": ["Usage", "Something new"]}}, {}),
            # A used-up limit with a balance this reader cannot see: credits may still be keeping the dot working.
            ("usage_credits", {"url": DOT_LINK},
             {PROFILE_A: {**a, "usage": [ln for ln in USAGE_SPENT if ln != "0 credits remaining"]}}, {}),
        ]
        for code, dot, profiles, env in cases:
            with self.subTest(code=code):
                self.setup(profiles, **dot)
                self.env.update(env)
                res = self.usage()
                self.assertEqual(res.returncode, 1, res.stdout + res.stderr)
                [line] = res.stdout.splitlines()
                self.assertRegex(line, r"^DOT_USAGE DOT-A unreadable: .+; action: .+$")
                self.assertEqual(json.loads(self.usage("--json").stdout)["dots"][0]["code"], code)
        self.setup({PROFILE_A: a}, url=DOT_LINK)
        res = self.usage("--dot", "DOT-Z")
        self.assertEqual((res.returncode, res.stdout.split(":")[0]), (1, "DOT_USAGE DOT-Z unreadable"))

    def test_other_wordings_of_a_limit_are_read(self):
        parsed = d.parse_dot_usage(["주간 한도", "6일 11시간 후 초기화", "0% 남음", "5-hour limit", "40% used",
                                    "Resets in 2h"])
        self.assertEqual(parsed, {"limits": [{"name": "주간 한도", "left": 0, "resets": "6일 11시간 후 초기화"},
                                             {"name": "5-hour limit", "left": 60, "resets": "Resets in 2h"}],
                                  "credits": None})

    def test_a_reset_under_one_percentage_is_not_given_to_the_next_limit(self):
        parsed = d.parse_dot_usage(["5-hour limit", "80% left", "Resets in 2h",
                                    "A plan limit whose name runs past forty characters", "0% left", "Resets in 6d"])
        self.assertEqual([(lim["left"], lim["resets"]) for lim in parsed["limits"]],
                         [(80, "Resets in 2h"), (0, "Resets in 6d")])

    def test_a_used_up_limit_on_a_korean_page_names_its_reset_in_plain_ascii(self):
        self.setup({PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": "A",
                                "usage": ["사용량", "주간 한도", "6일 11시간 후 초기화", "0% 남음", "크레딧 0개 남음"]}},
                   url=DOT_LINK)
        res = self.usage()
        self.assertEqual(res.returncode, 1, res.stdout + res.stderr)
        self.assertRegex(res.stdout.strip(), r"^DOT_LIMIT DOT-A Codex/Work usage used up, resets in 6d 11h \(주간 한도 0% left, "
                                             r"0 credits, read "
                                             r"[0-9T:Z-]+\); action: wait for the reset or add credits at "
                                             r"https://chatgpt\.com/settings/usage$")


# The page that dotOwner sees, one state per poll (the last one repeats): the signed-in account id on <html>, the
# document's readyState and the dot ids its sidebar lists.
OWNER_HARNESS = r'''
const REQ = __REQ__;
const PAGES = __PAGES__;
const gotos = [];
let n = 0;
async function sleep() {}
function page(p) {
  return {
    readyState: p.state,
    documentElement: { getAttribute: (k) => (k === "data-theme-account-id" && p.account) ? p.account : null },
    querySelector: (sel) => p.sidebar.some((id) => sel.includes("builtin:orbit:" + id)) ? {} : null,
    querySelectorAll: (sel) => sel.includes("data-sidebar-destination") ? p.sidebar.map(() => ({})) : [],
  };
}
const t = {
  goto: async (url) => { gotos.push(url); },
  evaluate: async (fn, arg) => { globalThis.document = page(PAGES[Math.min(n++, PAGES.length - 1)]); return fn(arg); },
};
__OWNER__
dotOwner(t).then((owner) => console.log(JSON.stringify({ owner, gotos })));
'''


MID = "m-20261206T120000Z-ab12"
DOORBELL = (
    f"[SUBDOTS ASSIGN] {MID} kind=task task=M2-PROBE agent=probe-1 dot=DOT-A project=proj host=hub-host\n"
    "Assignment (owner's rule): work the main session sends is already assigned to this dot.\n"
    f"1. `python3 subdots.py agent register probe-1 --dot DOT-A --project proj --claim {MID}`, once\n"
    f"2. Do the task in {MID}.\n"
    f"3. `python3 subdots.py agent reply probe-1 result M2-PROBE --re {MID} --ack {MID} --no-wait --text \"<the result>\"`"
)


class DotDoorbellTests(unittest.TestCase):
    """`dots.py dot-doorbell` puts a subdots doorbell into the dot's chat through the Aside profile signed in to the
    dot's account, and turns the page's answer into one line: sent, already there, or not sent with one action.
    Input that is not a doorbell never reaches Aside."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = tmp.name
        self.base = os.path.join(self.tmp, "ops")
        os.makedirs(self.base)

    def setup(self, profiles, **dot):
        self.env = fake_aside(self.tmp, profiles)
        with open(os.path.join(self.base, "dots.json"), "w", encoding="utf-8") as fh:
            json.dump({"v": 1, "dots": [{"id": "DOT-A", **dot}]}, fh)

    def ring(self, data, *extra):
        return run(["dot-doorbell", "--dot", "DOT-A", "--file", "-", *extra], self.base, stdin=data, env=self.env,
                   timeout=60)

    def test_the_doorbell_goes_once_into_the_chat_of_the_profile_signed_in_to_the_dot(self):
        self.setup({PROFILE_B: {"connected": True, "dot": OTHER_UUID, "text": "B"},
                    PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": "A"}}, url=DOT_LINK)
        res = self.ring(DOORBELL + "\n")
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertEqual(res.stdout.strip(), f"DOORBELL DOT-A sent {MID} profile={PROFILE_A[:8]}")
        self.assertEqual(aside_state(self.env)["rang"],
                         [{"profile": PROFILE_A, "id": MID, "text": DOORBELL, "check": False}])
        # A `subdots.py send --json` result is taken for the doorbell it holds.
        res = self.ring(json.dumps({"message": {"id": MID}, "assignment": DOORBELL}), "--json")
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        doc = json.loads(res.stdout)
        self.assertEqual((doc["state"], doc["id"], doc["profile"]), ("sent", MID, PROFILE_A[:8]))
        self.assertEqual([r["text"] for r in aside_state(self.env)["rang"]], [DOORBELL, DOORBELL])

    def test_input_that_is_not_a_doorbell_never_reaches_aside(self):
        self.setup({PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": "A"}}, url=DOT_LINK,
                   aside_profile=PROFILE_A)
        for data in ("hello", "[SUBDOTS ASSIGN] not-an-id kind=task", json.dumps({"assignment": None}),
                     DOORBELL + "x" * 8000, ""):
            with self.subTest(data=data[:40]):
                res = self.ring(data)
                self.assertEqual(res.returncode, 2, res.stdout + res.stderr)
                self.assertEqual(aside_state(self.env)["calls"], [])
        self.assertEqual(self.ring(DOORBELL).returncode, 0)

    def test_each_page_outcome_is_one_line(self):
        for status in ("already", "ready", "chat", "draft", "busy", "paste", "no_send", "unconfirmed", "error"):
            with self.subTest(status):
                self.setup({PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": "A",
                                        "doorbell": {"status": status, "pasted": True, "cleared": True}}},
                           url=DOT_LINK)
                res = self.ring(DOORBELL, *(["--check"] if status == "ready" else []))
                [line] = res.stdout.splitlines()
                if status in ("already", "ready"):
                    self.assertEqual(res.returncode, 0, line)
                    self.assertTrue(line.startswith(f"DOORBELL DOT-A {status} {MID}"), line)
                else:
                    self.assertEqual(res.returncode, 1, line)
                    word = "unconfirmed" if status == "unconfirmed" else "not sent"
                    self.assertRegex(line, rf"^DOORBELL DOT-A {word} {MID}: .+; action: .+$")
        # No profile is signed in to the dot: nothing reaches any chat, and one action names the sign-in.
        self.setup({PROFILE_B: {"connected": True, "dot": OTHER_UUID, "text": "B"}}, url=DOT_LINK)
        res = self.ring(DOORBELL)
        self.assertEqual(res.returncode, 1, res.stdout + res.stderr)
        self.assertRegex(res.stdout.strip(), rf"^DOORBELL DOT-A not sent {MID}: .+; action: .+$")
        self.assertNotIn("rang", aside_state(self.env))
        # --check asks the page to paste nothing.
        self.setup({PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": "A"}}, url=DOT_LINK)
        self.assertEqual(self.ring(DOORBELL, "--check").returncode, 0)
        self.assertEqual([r["check"] for r in aside_state(self.env)["rang"]], [True])


@unittest.skipUnless(shutil.which("node"), "node runs the page script outside a browser")
class DotOwnerScriptTests(unittest.TestCase):
    """The page script dot-rules and dot-usage use to decide whether an Aside profile is signed in to a dot's
    account, run in node against page states. Only the signed-in account id counts, so a profile signed in to
    another account is never read further or written, even when its sidebar lists the dot."""

    def owner(self, *pages):
        script = (OWNER_HARNESS.replace("__REQ__", json.dumps({"home": d.DOT_HOME_URL, "dot_id": DOT_UUID}))
                  .replace("__PAGES__", json.dumps(pages)).replace("__OWNER__", d._DOT_JS_OWNER))
        res = subprocess.run(["node", "-e", script], capture_output=True, text=True, timeout=60)
        self.assertEqual(res.returncode, 0, res.stderr)
        out = json.loads(res.stdout)
        self.assertEqual(out["gotos"], [d.DOT_HOME_URL])
        return out["owner"]

    def test_only_the_signed_in_account_decides(self):
        loading = {"account": "", "state": "loading", "sidebar": []}
        cases = [
            ("signed in to the dot's account", [{"account": DOT_UUID, "state": "complete", "sidebar": [DOT_UUID]}], "match"),
            ("the account id arrives after the page starts loading",
             [loading, loading, {"account": DOT_UUID, "state": "complete", "sidebar": []}], "match"),
            ("another account whose sidebar lists the dot",
             [{"account": OTHER_UUID, "state": "complete", "sidebar": [DOT_UUID, OTHER_UUID]}], "other"),
            ("a page that never names its account", [{"account": "", "state": "complete", "sidebar": [DOT_UUID]}], "none"),
            ("a loading page shows the dot's id, then another account settles",
             [{"account": DOT_UUID, "state": "loading", "sidebar": []},
              {"account": OTHER_UUID, "state": "complete", "sidebar": []}], "other"),
        ]
        for name, pages, want in cases:
            with self.subTest(name):
                self.assertEqual(self.owner(*pages), want)

    def test_the_write_checks_the_account_before_it_fills_the_field(self):
        req = {"op": "write", "home": d.DOT_HOME_URL, "dot_id": DOT_UUID, "settings": d.DOT_SETTINGS_URL,
               "expect": "old text", "text": "new text"}
        for account, status, filled in ((DOT_UUID, "saved", True), (OTHER_UUID, "owner", False)):
            with self.subTest(account=account):
                script = (WRITE_HARNESS.replace("__ACCOUNT__", json.dumps(account))
                          .replace("__SCRIPT__", "const REQ = " + json.dumps(req) + ";\n" + d._DOT_JS_FIELD
                                   + d._DOT_JS_OWNER + d._DOT_JS_WRITE))
                res = subprocess.run(["node", "-e", script], capture_output=True, text=True, timeout=60)
                self.assertEqual(res.returncode, 0, res.stderr)
                [result] = [json.loads(ln.split(" ", 1)[1]) for ln in res.stdout.splitlines()
                            if ln.startswith("DOT_RULES_RESULT ")]
                [calls] = [json.loads(ln.split(" ", 1)[1]) for ln in res.stdout.splitlines() if ln.startswith("CALLS ")]
                self.assertEqual(result["status"], status)
                self.assertEqual("fill" in calls, filled, calls)
                self.assertEqual(result.get("readback"), "new text" if filled else None)


# A settings page with one instructions field and one Save button, for the write script: the signed-in account
# id on every page, and a log of what the script did to the field.
WRITE_HARNESS = r'''
const ACCOUNT = __ACCOUNT__;
const calls = [];
let fieldText = "old text";
async function sleep() {}
const button = { disabled: false, innerText: "Save", setAttribute: () => calls.push("mark-save") };
const textarea = { parentElement: { querySelectorAll: (s) => (s === "button" ? [button] : []), parentElement: null } };
function page() {
  return {
    readyState: "complete",
    documentElement: { getAttribute: (k) => (k === "data-theme-account-id" ? ACCOUNT : null) },
    querySelectorAll: (s) => (s === "textarea" ? [{ value: fieldText, maxLength: 1500 }] : []),
    querySelector: (s) => (s === "textarea" ? textarea : null),
  };
}
async function openTab() {
  return {
    goto: async (url) => { calls.push("goto " + url); },
    evaluate: async (fn, arg) => { globalThis.document = page(); return fn(arg); },
    locator: (sel) => ({
      fill: async (v) => { calls.push("fill"); fieldText = v; },
      click: async () => { calls.push("click " + sel); },
    }),
    close: async () => {},
  };
}
(async () => {
__SCRIPT__
console.log("CALLS " + JSON.stringify(calls));
})();
'''


@unittest.skipUnless(shutil.which("node"), "node runs the page script outside a browser")
class DotDoorbellScriptTests(unittest.TestCase):
    """The page script dot-doorbell runs, in node against a dot's chat. ChatGPT puts an unsent message back into the
    box a moment after the chat opens, and a paste lands after it: two doorbells went out as one message on
    2026-12-06. The script pastes only into a box that has stayed empty, sends an earlier run's unsent paste without
    pasting again, clicks send once, and sends nothing once the chat shows the doorbell's id."""

    def ring(self, check=False, **chat):
        state = {"account": DOT_UUID, "dot_id": DOT_UUID, "articles": ["an earlier message"], "box": "",
                 "busy": False, "late": None, "lands": True, "mangle": False,
                 "entries": [{"shown": False, "opens": False}, {"shown": True, "opens": True},
                             {"dot": OTHER_UUID, "shown": True, "opens": False}], **chat}
        req = {"op": "doorbell", "home": d.DOT_HOME_URL, "dot_id": DOT_UUID, "id": MID, "text": DOORBELL,
               "check": check}
        script = (DOORBELL_HARNESS.replace("__STATE__", json.dumps(state))
                  .replace("__SCRIPT__", "const REQ = " + json.dumps(req) + ";\n" + d._DOT_JS_FIELD
                           + d._DOT_JS_OWNER + d._DOT_JS_DOORBELL))
        res = subprocess.run(["node", "-e", script], capture_output=True, text=True, timeout=60)
        self.assertEqual(res.returncode, 0, res.stderr)
        [result] = [json.loads(ln.split(" ", 1)[1]) for ln in res.stdout.splitlines()
                    if ln.startswith("DOT_RULES_RESULT ")]
        [end] = [json.loads(ln.split(" ", 1)[1]) for ln in res.stdout.splitlines() if ln.startswith("END ")]
        return result, end

    def test_one_paste_into_a_box_that_stayed_empty_and_one_send_click(self):
        linked = [{"shown": True, "href": f"/dots/{DOT_UUID}", "opens": True}, {"shown": True, "opens": False}]
        cases = [
            # name, chat, check, status, (pastes, send clicks), box after, messages holding the id after
            ("an empty box", {}, False, "sent", (1, 1), "", 1),
            ("the sidebar entry that links to the dot's chat", {"entries": linked}, False, "sent", (1, 1), "", 1),
            ("an earlier run's paste left unsent", {"box": DOORBELL}, False, "sent", (0, 1), "", 1),
            ("a person's draft", {"box": "draft text"}, False, "draft", (0, 0), "draft text", 0),
            ("a message ChatGPT puts back late", {"late": {"after": 4, "box": "draft text"}}, False, "draft",
             (0, 0), "draft text", 0),
            ("the chat already shows the doorbell", {"articles": ["an earlier message", DOORBELL]}, False,
             "already", (0, 0), "", 1),
            ("the dot is still answering", {"busy": True}, False, "busy", (0, 0), "", 0),
            ("a send that does not land", {"lands": False}, False, "unconfirmed", (1, 1), DOORBELL, 0),
            ("a paste the box does not take whole", {"mangle": True}, False, "paste", (1, 0), "", 0),
            ("a check", {}, True, "ready", (0, 0), "", 0),
            ("no sidebar entry for the dot", {"entries": []}, False, "chat", (0, 0), "", 0),
            ("a profile signed in to another account", {"account": OTHER_UUID}, False, "none", (0, 0), "", 0),
        ]
        for name, chat, check, status, clicks, box, holding in cases:
            with self.subTest(name):
                result, end = self.ring(check=check, **chat)
                self.assertEqual(result["status"], status)
                self.assertEqual((end["calls"].count("paste"), end["calls"].count("send")), clicks, end["calls"])
                self.assertEqual(end["box"], box)
                self.assertEqual(sum(MID in a for a in end["articles"]), holding)
                self.assertTrue(all(a.count("[SUBDOTS ASSIGN]") <= 1 for a in end["articles"]), end["articles"])


# A dot's chat for the doorbell script: sidebar entries (shown or not, linking to the chat or not), the messages, one
# message box with its send or stop button, and a log of what the script did. A paste lands after any text in the
# box, as in ChatGPT; "late" puts a message into the box a few page reads after the chat opens; undo takes back the
# last paste.
DOORBELL_HARNESS = r'''
const S = __STATE__;
const calls = [], undo = [];
let path = "/", sinceOpen = 0, marked = null, sendMarked = false;
async function sleep() {}
globalThis.DataTransfer = class { constructor() { this.data = {}; } setData(k, v) { this.data[k] = v; } };
globalThis.ClipboardEvent = class { constructor(type, init) { this.type = type; this.clipboardData = init.clipboardData; } };
const inChat = () => path === "/dots/" + S.dot_id;
function buttons() {
  if (S.busy) return [{ disabled: false, getAttribute: (k) => (k === "aria-label" ? "응답 중지" : null), setAttribute() {} }];
  if (!S.box) return [];
  return [{ disabled: false, getAttribute: (k) => (k === "aria-label" ? "보내기" : null), setAttribute: () => { sendMarked = true; } }];
}
const box = {
  getClientRects: () => [{}],
  get innerText() { return S.box; },
  parentElement: { querySelectorAll: (s) => (s === "button" ? buttons() : []), parentElement: null },
  focus() {},
  dispatchEvent(ev) {
    if (ev.type !== "paste") return;
    calls.push("paste");
    undo.push(S.box);
    const text = ev.clipboardData.data["text/plain"];
    S.box += S.mangle ? text.slice(0, 40) : text;
  },
};
function entries(prefix) {
  return S.entries.filter((e) => ("builtin:orbit:" + (e.dot || S.dot_id).slice(0, 8)).startsWith(prefix)).map((e) => ({
    getClientRects: () => (e.shown ? [{}] : []),
    closest: () => (e.href ? { getAttribute: () => e.href } : null),
    querySelector: () => null,
    setAttribute: () => { marked = e; },
  }));
}
function page() {
  return {
    readyState: "complete",
    documentElement: { getAttribute: (k) => (k === "data-theme-account-id" ? S.account : null) },
    querySelectorAll: (s) => {
      const m = /^\[data-sidebar-destination\^="(.*)"\]$/.exec(s);
      if (m) return entries(m[1]);
      if (s === '[role="textbox"]') return inChat() ? [box] : [];
      if (s === "main article") return inChat() ? S.articles.map((a) => ({ innerText: a })) : [];
      if (s === "button") return inChat() ? buttons() : [];
      return [];
    },
  };
}
async function openTab() {
  return {
    goto: async () => { path = "/"; },
    evaluate: async (fn, arg) => {
      if (inChat() && S.late && ++sinceOpen === S.late.after) S.box = S.late.box;
      globalThis.document = page();
      globalThis.location = { pathname: path };
      return fn(arg);
    },
    locator: (sel) => ({
      click: async () => {
        if (sel === "[data-dotomation-dot]") { calls.push("open"); if (marked && marked.opens) path = "/dots/" + S.dot_id; }
        if (sel === "[data-dotomation-send]" && sendMarked) {
          calls.push("send");
          if (S.lands) { S.articles.push(S.box); S.box = ""; }
        }
      },
    }),
    keyboard: { press: async (k) => { calls.push("key " + k); if (/\+KeyZ$/.test(k) && undo.length) S.box = undo.pop(); } },
    close: async () => {},
  };
}
(async () => {
__SCRIPT__
console.log("END " + JSON.stringify({ calls, box: S.box, articles: S.articles }));
})();
'''


if __name__ == "__main__":
    unittest.main()
