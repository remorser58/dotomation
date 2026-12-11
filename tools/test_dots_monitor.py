#!/usr/bin/env python3
"""Tests for dots_monitor: classifications, legacy lines, watch dedup, redaction, evidence.

Run with: python3 tools/test_dots_monitor.py
No network, no ssh and no gh: a fake transport serves synthetic ledger and daemon
log dumps, and a fake gh answers the evidence lookups.
"""

import contextlib
import io
import json
import os
import re
import shlex
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

sys.dont_write_bytecode = True  # leave no __pycache__ next to the tool
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import dots_monitor as dm  # noqa: E402

NOW = datetime(2026, 11, 22, 21, 40, 0, tzinfo=timezone.utc)


def stamp(minutes_ago=0, seconds_ago=0):
    return dm.iso(NOW - timedelta(minutes=minutes_ago, seconds=seconds_ago))


def record(agent="writer", minutes_ago=5, state="step", evidence="MATCH-CHECK",
           note="did the step", task="task-1/1", role="구현", project="example",
           host="local", **extra):
    body = {
        "t": stamp(minutes_ago),
        "agent": agent,
        "role": role,
        "model": "requested gpt-6.3-astra persistent; runtime does not display effective",
        "project": project,
        "task": task,
        "state": state,
        "host": host,
        "note": note,
        "evidence": evidence,
    }
    body.update(extra)
    return json.dumps(body, ensure_ascii=False)


TEST_NONCE = "0123456789abcdef"
NONCE_RE = re.compile(r"==(?:DOT|LOG) ([0-9a-f]{16}) ")


def tag(name, nonce, *rest):
    """A dump sentinel; ``nonce=None`` gives the pre-nonce framing of 50e0272."""
    return " ".join([name] + ([nonce] if nonce else []) + [str(r) for r in rest])


def ledger_dump(files_by_dot, rosters=None, sizes=None, nonce=TEST_NONCE, nodirs=()):
    """Build the framed dump that ledger_script() produces."""
    rosters = rosters or {}
    sizes = sizes or {}
    lines = []
    for dot in list(files_by_dot) + [d for d in nodirs if d not in files_by_dot]:
        lines.append(tag("==DOT", nonce, dot))
        if dot in nodirs:
            lines.append(tag("==NODIR", nonce))
            continue
        payload = dict(files_by_dot[dot])
        if dot in rosters:
            payload["roster.json"] = json.dumps(rosters[dot], ensure_ascii=False)
        for name, text in payload.items():
            size = sizes.get((dot, name), len(text.encode("utf-8")))
            lines.append(tag("==FILE", nonce, name, size))
            lines.append(text)
            lines.append(tag("==END", nonce))
    return "\n".join(lines) + "\n"


def activity_dump(paths_text, sizes=None, nonce=TEST_NONCE):
    """Build the framed dump that activity_script() produces."""
    sizes = sizes or {}
    lines = []
    for index, text in enumerate(paths_text):
        lines.append(tag("==LOG", nonce, index))
        if text is None:
            lines.append(tag("==MISSING", nonce))
            continue
        lines.append(tag("==SIZE", nonce, sizes.get(index, len(text.encode("utf-8")))))
        lines.append(text)
        lines.append(tag("==END", nonce))
    return "\n".join(lines) + "\n"


def log_line(minutes_ago, path="mcp/core", status="200", extra=""):
    return "%s  info   request POST %s \u2192 %s in 120ms%s" % (
        stamp(minutes_ago), path, status, extra)


class FakeTransport:
    """Answers the generated scripts with synthetic dumps.

    The dumps are framed with the nonce read from the script itself, so a
    mismatch between ledger_script()/activity_script() and their parsers fails
    here instead of only on a real host.
    """

    def __init__(self, files=None, rosters=None, activity_texts=None, gh=None,
                 failures=None, sizes=None, nodirs=()):
        self.files = files or {}
        self.rosters = rosters or {}
        self.activity_texts = activity_texts or []
        self.gh_map = gh or {}
        self.failures = failures or {}
        self.sizes = sizes or {}
        self.nodirs = tuple(nodirs)
        self.gh_calls = []
        self.scripts = []

    def run(self, host, script):
        self.scripts.append(script)
        if host in self.failures:
            return None, self.failures[host]
        found = NONCE_RE.search(script)
        nonce = found.group(1) if found else None
        if "==DOT" in script:
            return ledger_dump(self.files, self.rosters, self.sizes, nonce, self.nodirs), None
        return activity_dump(self.activity_texts, None, nonce), None

    def gh(self, endpoint, jq):
        self.gh_calls.append(endpoint)
        if endpoint in self.gh_map:
            return self.gh_map[endpoint]
        return None, "gh: Not Found (HTTP 404)"


def base_config(dots=("DOT-A",), activity=None, repos=("owner/repo",), enabled=True):
    return {
        "ledger": {"host": "local", "root": "~/live", "dots": list(dots)},
        "dots": {dot: {"account": 17} for dot in dots},
        "activity": activity if activity is not None else [
            {"dot": "DOT-A", "host": "local", "label": "local", "path": "~/wgpt/app.log"}],
        "github": {"enabled": enabled, "repos": list(repos), "cache_seconds": 0,
                   "max_lookups": 40},
        "thresholds": {"stall_minutes": 30, "active_window_minutes": 15,
                       "long_window_minutes": 60},
        "limits": {"tail_bytes": 262144, "command_timeout_seconds": 5,
                   "gh_timeout_seconds": 5},
    }


def snapshot_for(files, activity_text=None, roster=None, gh=None, config=None,
                 failures=None, sizes=None, nodirs=()):
    config = config or base_config()
    transport = FakeTransport(
        files=files,
        rosters={config["ledger"]["dots"][0]: roster} if roster else None,
        activity_texts=[activity_text] if activity_text is not None else [],
        gh=gh, failures=failures, sizes=sizes, nodirs=nodirs)
    errors = []
    snapshot = dm.build_snapshot(config, transport, NOW, errors)
    return snapshot, transport, errors


def rows(snapshot, dot="DOT-A"):
    return {row["agent"]: row for row in snapshot["dots"][dot]["agents"]}


# ---------------------------------------------------------------------------


class TestRedaction(unittest.TestCase):
    def test_github_and_sk_tokens_are_removed(self):
        for text in ("ghp_ABCDEFGHIJKLMNOPQRSTUVWX", "github_pat_11ABCDEFG0123456789_abcdefghijklmnopqrst",
                     "sk-abcdefghijklmnop1234"):
            self.assertIn("[REDACTED]", dm.redact(text), text)

    def test_key_value_secrets_are_removed(self):
        self.assertNotIn("hunter2", dm.redact("token=hunter2"))
        self.assertNotIn("abc123", dm.redact("api_key: abc123"))
        self.assertNotIn("deadbeef", dm.redact("?access_token=deadbeef&x=1"))

    def test_prefixed_credentials_and_bearer_headers_are_redacted(self):
        sha = "9f610ad13a6cbaeadcf33d80b6a0cb2de3c8d1db"
        for label, secret in (
            ("DATABASE_PASSWORD=", "hunter2"),
            ("MY_API_KEY=", "abcd1234efgh5678"),
            ("OPENAI_API_KEY=", "feedface"),
            ("SERVICE_KEY=", "shortkey"),
            ("Authorization: Bearer ", "0123456789abcdef0123456789abcdef"),
        ):
            with self.subTest(label=label):
                text = dm.redact(label + secret + " task=task-1/1 base=" + sha)
                self.assertNotIn(secret, text)
                self.assertIn("[REDACTED]", text)
                self.assertIn("task=task-1/1 base=" + sha, text)

    def test_commit_sha_survives(self):
        sha = "9f610ad13a6cbaeadcf33d80b6a0cb2de3c8d1db"
        self.assertEqual(dm.redact("base %s" % sha), "base %s" % sha)

    def test_hyphenated_task_id_survives(self):
        task = "alpha-intake-20261122T2100Z/1"
        self.assertEqual(dm.redact(task), task)

    def test_high_entropy_token_is_removed(self):
        token = "aB3dE5gH7jK9mN1pQ2sT4vW6yZ8bC0dF"
        self.assertEqual(dm.redact(token), "[REDACTED]")

    def test_mcp_path_secret_is_removed(self):
        text = "http://127.0.0.1:54859/mcp/core/pH2N0yfbENMEyXEhWwI1sd51z3XJhpG1Mg"
        self.assertNotIn("pH2N0yfb", dm.redact(text))
        self.assertIn("/mcp/core/[REDACTED]", dm.redact(text))


class TestRecordParsing(unittest.TestCase):
    def test_valid_record(self):
        rec, reason = dm.parse_record_line(record())
        self.assertIsNone(reason)
        self.assertEqual(rec["agent"], "writer")
        self.assertEqual(rec["_t"], dm.parse_ts(stamp(5)))

    def test_fractional_seconds_and_offset(self):
        line = record().replace(stamp(5), "2026-11-22T21:35:00.123456+00:00")
        rec, reason = dm.parse_record_line(line)
        self.assertIsNone(reason)
        self.assertEqual(rec["_t"].second, 0)
        self.assertEqual(rec["_t"].microsecond, 123456)

    def test_timestamp_alias_is_legacy(self):
        body = json.loads(record())
        body["timestamp"] = body.pop("t")
        _, reason = dm.parse_record_line(json.dumps(body))
        self.assertIn("timestamp", reason)

    def test_missing_and_extra_fields_are_legacy(self):
        body = json.loads(record())
        body.pop("host")
        self.assertIn("missing host", dm.parse_record_line(json.dumps(body))[1])
        body = json.loads(record())
        body["extra"] = "x"
        self.assertIn("extra extra", dm.parse_record_line(json.dumps(body))[1])

    def test_unknown_state_is_legacy(self):
        _, reason = dm.parse_record_line(record(state="running"))
        self.assertIn("state 'running'", reason)

    def test_multiline_and_empty_values_are_legacy(self):
        self.assertIn("spans lines", dm.parse_record_line(record(note="a\nb"))[1])
        self.assertIn("empty note", dm.parse_record_line(record(note=""))[1])

    def test_not_json_is_legacy(self):
        self.assertIn("not JSON", dm.parse_record_line("{oops")[1])
        self.assertIn("not a JSON object", dm.parse_record_line("[1,2]")[1])

    def test_bad_timestamp_is_legacy(self):
        self.assertIn("not RFC 3339", dm.parse_record_line(record(t="yesterday"))[1])


class TestLedgerFraming(unittest.TestCase):
    def test_parse_dump(self):
        dump = dm.parse_ledger_dump(ledger_dump({"DOT-A": {"writer.jsonl": record()}},
                                                {"DOT-A": {"dot": "DOT-A", "slots": []}}),
                                    TEST_NONCE)
        self.assertEqual(sorted(dump["DOT-A"]["files"]), ["roster.json", "writer.jsonl"])
        self.assertIn('"agent": "writer"', dump["DOT-A"]["files"]["writer.jsonl"]["text"])

    def test_split_tail_drops_partial_first_line(self):
        text = '{"half": true}\n{"full": true}'
        self.assertEqual(dm.split_tail(text, 40, 20), '{"full": true}')
        self.assertEqual(dm.split_tail(text, 10, 20), text)

    def test_truncated_file_keeps_complete_lines(self):
        first = record(agent="writer", minutes_ago=60)
        body = first + "\n" + record(agent="writer", minutes_ago=5)
        dump = dm.parse_ledger_dump(ledger_dump({"DOT-A": {"writer.jsonl": body}},
                                                sizes={("DOT-A", "writer.jsonl"): 9999}),
                                    TEST_NONCE)
        data = dm.read_dot("DOT-A", dump, 100)
        self.assertEqual(len(data["agents"]["writer"]["records"]), 1)
        self.assertEqual(len(data["agents"]["writer"]["legacy"]), 0)

    def test_content_cannot_forge_sentinels(self):
        # Bare or wrong-nonce sentinels inside a file are file content, not framing.
        body = "\n".join([record(minutes_ago=9), "==END", "==DOT DOT-B",
                          "==END ffffffffffffffff", record(minutes_ago=2, state="done")])
        dump = dm.parse_ledger_dump(ledger_dump({"DOT-A": {"writer.jsonl": body}},
                                                nonce=TEST_NONCE), TEST_NONCE)
        self.assertEqual(list(dump), ["DOT-A"])
        data = dm.read_dot("DOT-A", dump, 262144)
        records = data["agents"]["writer"]["records"]
        self.assertEqual([r["state"] for r in records], ["step", "done"])
        self.assertEqual(len(data["agents"]["writer"]["legacy"]), 3)

    def test_activity_content_cannot_end_a_section(self):
        text = log_line(2) + "\n==END\n" + log_line(1)
        dump = dm.parse_activity_dump(activity_dump([text]), TEST_NONCE)
        self.assertEqual(dump["0"]["text"].count("request POST"), 2)

    def test_generated_scripts_parse_on_a_real_shell(self):
        with tempfile.TemporaryDirectory() as root:
            os.mkdir(os.path.join(root, "DOT-A"))
            with open(os.path.join(root, "DOT-A", "writer.jsonl"), "w", encoding="utf-8") as fh:
                fh.write(record() + "\n==END\n==DOT DOT-B\n")
            log = os.path.join(root, "app.log")
            with open(log, "w", encoding="utf-8") as fh:
                fh.write(log_line(1) + "\n==END\n")
            transport = dm.Transport(10, 10)
            nonce = dm.new_nonce()
            out, error = transport.run("local", dm.ledger_script(root, ["DOT-A", "DOT-B"],
                                                                 262144, nonce))
            self.assertIsNone(error)
            dump = dm.parse_ledger_dump(out, nonce)
            self.assertFalse(dump["DOT-A"]["nodir"])
            self.assertTrue(dump["DOT-B"]["nodir"])
            self.assertIn("==DOT DOT-B", dump["DOT-A"]["files"]["writer.jsonl"]["text"])
            out, error = transport.run("local", dm.activity_script([log, root + "/none"],
                                                                   262144, nonce))
            self.assertIsNone(error)
            dump = dm.parse_activity_dump(out, nonce)
            self.assertIn("==END", dump["0"]["text"])
            self.assertIsNone(dump["1"]["text"])

    def test_unreadable_live_files_and_activity_logs_are_reported(self):
        with tempfile.TemporaryDirectory() as tmp:
            dot = Path(tmp) / "DOT-A"
            dot.mkdir()
            log = Path(tmp) / "app.log"
            for path, text in ((dot / "writer.jsonl", record()),
                               (dot / "roster.json", '{"slots": []}'),
                               (log, log_line(1))):
                path.write_text(text, encoding="utf-8")
                path.chmod(0)
                if os.access(path, os.R_OK):
                    self.skipTest("the test user can read files with mode 000")
            config = base_config(activity=[{"dot": "DOT-A", "host": "local", "path": str(log)}])
            config["ledger"]["root"] = tmp
            snapshot = dm.build_snapshot(config, dm.Transport(10, 10), NOW)

        table = dm.render_table(snapshot)
        self.assertIn("DOTS_ERROR ledger DOT-A: writer.jsonl unreadable", table)
        self.assertIn("DOTS_ERROR ledger DOT-A: roster.json unreadable", table)
        self.assertIn("DOTS_ERROR activity " + str(log) + " unreadable", table)
        self.assertEqual(snapshot["dots"]["DOT-A"]["activity"], {})

    def test_ledger_caps_live_files_per_dot_and_reports_overflow(self):
        with tempfile.TemporaryDirectory() as tmp:
            dot = Path(tmp) / "DOT-A"
            dot.mkdir()
            for index in range(1, 203):
                agent = "writer-%03d" % index
                (dot / (agent + ".jsonl")).write_text(record(agent=agent), encoding="utf-8")
            (dot / "roster.json").write_text('{"coordinator": "lead"}', encoding="utf-8")
            other = Path(tmp) / "DOT-B"
            other.mkdir()
            (other / "writer.jsonl").write_text(record(), encoding="utf-8")
            (other / "roster.json").write_text('{"coordinator": "second"}', encoding="utf-8")
            config = base_config(dots=("DOT-A", "DOT-B"), activity=[])
            config["ledger"]["root"] = tmp
            snapshot = dm.build_snapshot(config, dm.Transport(10, 10), NOW)

        self.assertEqual(set(rows(snapshot)), {"writer-%03d" % i for i in range(1, 201)})
        self.assertEqual(list(rows(snapshot, "DOT-B")), ["writer"])
        self.assertEqual(snapshot["dots"]["DOT-A"]["roster"]["coordinator"], "lead")
        self.assertEqual(snapshot["dots"]["DOT-B"]["roster"]["coordinator"], "second")
        self.assertEqual(len(snapshot["errors"]), 1)
        self.assertIn("DOTS_ERROR ledger DOT-A: more than 200 live files", dm.render_table(snapshot))


class TestMissingLiveDirectory(unittest.TestCase):
    def test_missing_live_directory_is_a_ledger_error(self):
        snapshot, _, errors = snapshot_for({}, activity_text=log_line(1), nodirs=("DOT-A",))
        self.assertEqual(snapshot["dots"]["DOT-A"]["agents"], [])
        self.assertTrue(any(e["source"] == "ledger" and "DOT-A" in e["detail"]
                            and "missing" in e["detail"] for e in errors), errors)
        self.assertIn("DOTS_ERROR ledger DOT-A: live directory missing", dm.render_table(snapshot))

    def test_unreachable_host_is_reported_once(self):
        _, _, errors = snapshot_for({}, failures={"local": "exit 255: connection refused"})
        self.assertEqual(len([e for e in errors if e["source"] == "ledger"]), 1)

    def test_snapshot_exits_two_when_a_live_directory_is_missing(self):
        config = base_config(activity=[], enabled=False)
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            with open(path, "w", encoding="utf-8") as fh:
                json.dump(config, fh)
            fake = FakeTransport(files={}, nodirs=("DOT-A",))
            out = io.StringIO()
            with mock.patch.object(dm, "Transport", lambda *a, **k: fake), \
                    contextlib.redirect_stdout(out):
                code = dm.main(["--config", path, "snapshot"])
        self.assertEqual(code, 2)
        self.assertIn("DOTS_ERROR ledger", out.getvalue())


class TestActivity(unittest.TestCase):
    def test_counts_exclude_probes_and_other_paths(self):
        text = "\n".join([
            log_line(2),
            log_line(3, extra=" calls=2 ingress_ms=1"),
            log_line(4, extra=" (tunnel probe)"),
            log_line(5, path="mcp/desktop"),
            log_line(20),
            log_line(50),
            log_line(90),
            "2026-11-22T21:00:00.000Z  info   session catalog ready",
        ])
        windows = {"short": timedelta(minutes=15), "long": timedelta(minutes=60)}
        counted = dm.count_calls(text, len(text), 262144, NOW, windows)
        self.assertEqual(counted["calls"]["short"], 2)
        self.assertEqual(counted["calls"]["long"], 4)
        self.assertEqual(counted["last_call_at"], dm.parse_ts(stamp(2)))
        self.assertFalse(counted["partial"])

    def test_partial_window_when_log_starts_late(self):
        text = log_line(1) + "\n" + log_line(2)
        windows = {"short": timedelta(minutes=15), "long": timedelta(minutes=60)}
        self.assertTrue(dm.count_calls(text, len(text), 262144, NOW, windows)["partial"])

    def test_activity_dump_indexes(self):
        dump = dm.parse_activity_dump(activity_dump(["a", None]), TEST_NONCE)
        self.assertEqual(dump["0"]["text"], "a")
        self.assertIsNone(dump["1"]["text"])

    def test_missing_log_reports_error(self):
        snapshot, _, errors = snapshot_for({"DOT-A": {"writer.jsonl": record()}}, activity_text=None)
        self.assertTrue(any(e["source"] == "activity" for e in errors))
        self.assertIn("DOTS_ERROR", dm.render_table(snapshot))


class TestClassification(unittest.TestCase):
    def test_working_when_tool_calls_follow_the_record(self):
        snapshot, _, _ = snapshot_for({"DOT-A": {"writer.jsonl": record(minutes_ago=5)}},
                                      activity_text=log_line(2))
        self.assertEqual(rows(snapshot)["writer"]["classification"], "WORKING")

    def test_quiet_when_record_is_newer_than_every_call(self):
        snapshot, _, _ = snapshot_for({"DOT-A": {"writer.jsonl": record(minutes_ago=5)}},
                                      activity_text=log_line(9))
        row = rows(snapshot)["writer"]
        self.assertEqual(row["classification"], "QUIET")
        self.assertEqual(row["activity_since_record"], 0)

    def test_stalled_after_thirty_minutes(self):
        snapshot, _, _ = snapshot_for({"DOT-A": {"writer.jsonl": record(minutes_ago=45)}},
                                      activity_text=log_line(1))
        self.assertEqual(rows(snapshot)["writer"]["classification"], "STALLED")

    def test_blocked_wins_over_age(self):
        snapshot, _, _ = snapshot_for(
            {"DOT-A": {"writer.jsonl": record(minutes_ago=90, state="blocked",
                                         evidence="local-token")}})
        self.assertEqual(rows(snapshot)["writer"]["classification"], "BLOCKED")

    def test_done_with_resolved_evidence(self):
        gh = {"repos/owner/repo/pulls/7": ({"state": "open", "draft": False,
                                            "merged": False, "head": "a" * 40,
                                            "merge": None}, None)}
        snapshot, _, _ = snapshot_for(
            {"DOT-A": {"writer.jsonl": record(minutes_ago=5, state="done",
                                         evidence="https://github.com/owner/repo/pull/7")}},
            gh=gh)
        row = rows(snapshot)["writer"]
        self.assertEqual(row["classification"], "DONE")
        self.assertEqual(row["evidence_status"], "resolved")

    def test_done_on_local_only_evidence_is_unproven(self):
        snapshot, _, _ = snapshot_for(
            {"DOT-A": {"writer.jsonl": record(minutes_ago=5, state="done",
                                         evidence="MATCH-REDTEAM-CHECK")}})
        row = rows(snapshot)["writer"]
        self.assertEqual(row["classification"], "UNPROVEN")
        self.assertEqual(row["evidence_status"], "local")

    def test_done_on_missing_pull_request_is_unproven(self):
        snapshot, _, _ = snapshot_for(
            {"DOT-A": {"writer.jsonl": record(minutes_ago=5, state="done",
                                         evidence="https://github.com/owner/repo/pull/404")}})
        row = rows(snapshot)["writer"]
        self.assertEqual(row["classification"], "UNPROVEN")
        self.assertEqual(row["evidence_status"], "unresolved")

    def test_unresolved_evidence_on_a_step_is_unproven(self):
        snapshot, _, _ = snapshot_for(
            {"DOT-A": {"writer.jsonl": record(minutes_ago=5,
                                         evidence="https://github.com/owner/repo/pull/404")}})
        self.assertEqual(rows(snapshot)["writer"]["classification"], "UNPROVEN")

    def test_unknown_resolver_keeps_done_but_flags_it(self):
        snapshot, _, errors = snapshot_for(
            {"DOT-A": {"writer.jsonl": record(minutes_ago=5, state="done",
                                         evidence="https://github.com/owner/repo/pull/7")}},
            gh={"repos/owner/repo/pulls/7": (None, "error connecting to api.github.com")})
        row = rows(snapshot)["writer"]
        self.assertEqual(row["evidence_status"], "unknown")
        self.assertEqual(row["classification"], "DONE")
        self.assertTrue(any(e["source"] == "github" for e in errors))

    def test_legacy_only_agent(self):
        legacy = json.dumps({"timestamp": stamp(1), "agent": "old", "state": "step"})
        snapshot, _, _ = snapshot_for({"DOT-A": {"old.jsonl": legacy}})
        row = rows(snapshot)["old"]
        self.assertEqual(row["classification"], "LEGACY")
        self.assertEqual(row["state"], "unconfirmed")
        self.assertEqual(row["legacy_lines"], 1)
        self.assertIn("timestamp", row["legacy_reasons"][0])

    def test_legacy_lines_are_not_dropped_when_v1_lines_exist(self):
        body = json.dumps({"timestamp": stamp(30)}) + "\n" + record(minutes_ago=2)
        snapshot, _, _ = snapshot_for({"DOT-A": {"writer.jsonl": body}},
                                      activity_text=log_line(1))
        row = rows(snapshot)["writer"]
        self.assertEqual(row["classification"], "WORKING")
        self.assertEqual(row["legacy_lines"], 1)

    def test_roster_slot_without_file(self):
        snapshot, _, _ = snapshot_for(
            {"DOT-A": {"writer.jsonl": record()}},
            roster={"dot": "DOT-A", "slots": [{"agent": "writer", "role": "구현"},
                                              {"agent": "ghost", "role": "검토"}]})
        row = rows(snapshot)["ghost"]
        self.assertEqual(row["classification"], "NO_RECORD")
        self.assertFalse(row["file_present"])
        self.assertIn("roster slot without live file", dm.render_table(snapshot))

    def test_non_list_roster_entries_are_dropped_and_reported(self):
        for entries in ({"slots": 3, "agents": 1.5, "actors": True},
                        {"slots": {}, "agents": "x", "actors": None}):
            with self.subTest(entries=entries):
                snapshot, _, _ = snapshot_for(
                    {"DOT-A": {"writer.jsonl": record()}}, roster=entries)
                self.assertEqual(list(rows(snapshot)), ["writer"])
                self.assertIn("DOTS_ERROR roster DOT-A: 3 roster slot(s) dropped",
                              dm.render_table(snapshot))

    def test_non_object_roster_json_is_reported(self):
        for roster in ([1, 2], "x", 5):
            with self.subTest(roster=roster):
                snapshot, _, _ = snapshot_for(
                    {"DOT-A": {"writer.jsonl": record()}}, roster=roster)
                self.assertIn("DOTS_ERROR roster DOT-A: roster.json is not an object",
                              dm.render_table(snapshot))

    def test_file_without_roster_slot_is_reported(self):
        snapshot, _, _ = snapshot_for(
            {"DOT-A": {"extra-agent.jsonl": record(agent="extra-agent")}},
            roster={"dot": "DOT-A", "slots": [{"agent": "writer"}]})
        self.assertEqual(snapshot["dots"]["DOT-A"]["unrostered"], ["extra-agent"])
        self.assertIn("without roster slot", dm.render_table(snapshot))

    def test_json_snapshot_shape(self):
        snapshot, _, _ = snapshot_for({"DOT-A": {"writer.jsonl": record()}},
                                      activity_text=log_line(1))
        row = rows(snapshot)["writer"]
        for key in ("role", "task", "state", "age_seconds", "classification", "note",
                    "evidence_status", "evidence"):
            self.assertIn(key, row)
        parsed = json.loads(dm.render_json(snapshot))
        self.assertEqual(parsed["dots"]["DOT-A"]["agents"][0]["classification"], "WORKING")
        self.assertEqual(parsed["dots"]["DOT-A"]["activity"]["local"]["calls_15m"], 1)

    def test_ledger_failure_is_reported_and_not_fatal(self):
        snapshot, _, errors = snapshot_for({"DOT-A": {"writer.jsonl": record()}},
                                           failures={"local": "timed out after 5s"})
        self.assertEqual(snapshot["dots"]["DOT-A"]["agents"], [])
        self.assertTrue(any(e["source"] == "ledger" for e in errors))

    def test_done_on_stale_pull_request_head_is_unproven(self):
        gh = {"repos/owner/repo/pulls/7": ({"state": "open", "draft": False,
                                            "merged": False, "head": "1" * 40,
                                            "merge": None}, None)}
        snapshot, _, _ = snapshot_for(
            {"DOT-A": {"writer.jsonl": record(
                minutes_ago=5, state="done",
                evidence="https://github.com/owner/repo/pull/7 @" + "2" * 40)}},
            gh=gh)
        row = rows(snapshot)["writer"]
        self.assertEqual(row["evidence_status"], "stale")
        self.assertEqual(row["classification"], "UNPROVEN")

    def test_legacy_only_agent_past_the_threshold_is_stalled(self):
        old = json.dumps({"timestamp": stamp(90), "agent": "old", "state": "step"})
        undated = json.dumps({"agent": "undated", "state": "step"})
        snapshot, _, _ = snapshot_for({"DOT-A": {"old.jsonl": old, "undated.jsonl": undated}},
                                      activity_text=log_line(1))
        found = rows(snapshot)
        self.assertEqual(found["old"]["classification"], "STALLED")
        self.assertEqual(found["old"]["legacy_last_at"], stamp(90))
        self.assertIsNone(found["old"]["last_record_at"])
        self.assertEqual(found["undated"]["classification"], "STALLED")

    def test_legend_uses_configured_stall_threshold(self):
        config = base_config()
        config["thresholds"]["stall_minutes"] = 5
        snapshot, _, _ = snapshot_for({"DOT-A": {"writer.jsonl": record(minutes_ago=7)}},
                                      config=config)
        self.assertEqual(rows(snapshot)["writer"]["classification"], "STALLED")
        table = dm.render_table(snapshot)
        self.assertIn("older than 5m", table)
        self.assertNotIn("30m", table)

    def test_file_name_that_is_not_a_token_is_skipped_and_reported(self):
        snapshot, _, errors = snapshot_for(
            {"DOT-A": {"writer.jsonl": record(), "bad name.jsonl": record(agent="bad")}})
        self.assertEqual(sorted(rows(snapshot)), ["writer"])
        self.assertTrue(any(e["source"] == "ledger" and "1 live file(s) skipped" in e["detail"]
                            for e in errors), errors)


class TestReviewRegressions(unittest.TestCase):
    """Blocking findings from the review of 50e0272; each test fails on that commit."""

    def test_json_output_redacts_every_field(self):
        snapshot, _, _ = snapshot_for(
            {"DOT-A": {"writer.jsonl": record(task="api_key=SECRETTASK2",
                                              role="password=SECRETROLE3",
                                              project="ghp_" + "A" * 36)}},
            activity_text=log_line(1),
            roster={"coordinator": "ghp_" + "D" * 36, "slots": [{"agent": "writer"}]})
        text = dm.render_json(snapshot)
        for secret in ("SECRETTASK2", "SECRETROLE3", "ghp_AAAA", "ghp_DDDD"):
            self.assertNotIn(secret, text)
        self.assertEqual(json.loads(text)["dots"]["DOT-A"]["agents"][0]["agent"], "writer")

    def test_watch_json_events_are_redacted(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            dm.emit_event({"event": "DOTS_BLOCKED", "dot": "DOT-A", "agent": "writer",
                           "detail": {"role": "ghp_" + "B" * 36, "task": "api_key=SECRET9"}},
                          True)
        self.assertNotIn("SECRET9", out.getvalue())
        self.assertNotIn("ghp_BBBB", out.getvalue())
        self.assertEqual(json.loads(out.getvalue())["agent"], "writer")

    def test_table_redacts_and_flattens_roster_coordinator(self):
        snapshot, _, _ = snapshot_for(
            {"DOT-A": {"writer.jsonl": record()}},
            roster={"coordinator": "ghp_" + "C" * 36 + "\nDOTS_ERROR ledger forged",
                    "updated_at": "2026\nDOTS_STALLED forged", "slots": [{"agent": "writer"}]})
        table = dm.render_table(snapshot)
        self.assertNotIn("ghp_CCCC", table)
        lines = table.splitlines()
        self.assertFalse([l for l in lines if l.startswith("DOTS_ERROR ledger forged")])
        self.assertFalse([l for l in lines if l.startswith("DOTS_STALLED forged")])

    def test_forged_roster_agent_id_is_dropped_and_reported(self):
        forged = "bad\nDOTS_ERROR ledger fake line"
        snapshot, _, errors = snapshot_for(
            {"DOT-A": {"writer.jsonl": record()}},
            roster={"slots": [{"agent": "writer"}, {"agent": forged}, {"agent": 7}, "x"]})
        table = dm.render_table(snapshot)
        self.assertFalse([l for l in table.splitlines()
                          if l.startswith("DOTS_ERROR ledger fake line")], table)
        self.assertEqual(sorted(rows(snapshot)), ["writer"])
        self.assertTrue(any(e["source"] == "roster" and "3 roster slot(s) dropped" in e["detail"]
                            for e in errors), errors)
        self.assertNotIn("fake line", json.dumps(errors))


class TestRelease103(unittest.TestCase):
    def test_conversation_permalink_resolves_only_the_exact_comment_and_parent(self):
        endpoint = "repos/o/r/issues/comments/123"
        for route in ("issues", "pull"):
            url = f"https://github.com/o/r/{route}/24#issuecomment-123"
            for data, error, expected in (({"id": 123, "html_url": url}, None, "resolved"),
                                          ({"id": 124, "html_url": url}, None, "unresolved"),
                                          ({"id": 123, "html_url": url.replace("/24#", "/25#")}, None, "unresolved"),
                                          ({"id": 123}, None, "unresolved"), (None, "HTTP 404", "unresolved")):
                with self.subTest(route=route, data=data, error=error):
                    transport = FakeTransport(gh={endpoint: (data, error)})
                    resolver = dm.EvidenceResolver(base_config(), transport, NOW, [])
                    self.assertEqual(dm.evidence_status(url, resolver)[0], expected)
                    self.assertEqual(transport.gh_calls, [endpoint])

    def test_post_permission_io_failure_discards_incomplete_samples(self):
        # Ordinary count/read errors in a local shell; every fixture path is readable.
        for failed_tool, result in (("wc", "printf partial; return 1"), ("tail", "printf partial; return 1"),
                                    ("tail", "printf fixture-diagnostic >&2; return 0")):
            with self.subTest(tool=failed_tool, result=result), tempfile.TemporaryDirectory() as root:
                dot = Path(root) / "DOT-A"
                dot.mkdir()
                (dot / "writer.jsonl").write_text(record(), encoding="utf-8")
                (dot / "roster.json").write_text("{}", encoding="utf-8")
                log = Path(root) / "activity.log"
                log.write_text(log_line(1), encoding="utf-8")
                config = base_config(activity=[{"dot": "DOT-A", "host": "local", "path": str(log)}])
                config["ledger"]["root"] = root
                class FailedRead(dm.Transport):
                    def run(self, host, script):
                        stub = failed_tool + "() { " + result + "; }\n"
                        return super().run(host, stub + script)
                snap = dm.build_snapshot(config, FailedRead(), NOW)
                table = dm.render_table(snap)
                self.assertIn("DOTS_ERROR ledger DOT-A: writer.jsonl unreadable", table)
                self.assertIn("DOTS_ERROR ledger DOT-A: roster.json unreadable", table)
                self.assertIn("DOTS_ERROR activity " + str(log) + " unreadable", table)
                self.assertNotIn("partial", json.dumps(snap["errors"]))
                self.assertNotIn("fixture-diagnostic", json.dumps(snap))
                self.assertEqual(rows(snap), {})
                self.assertEqual(snap["dots"]["DOT-A"]["activity"], {})

    def test_stderr_with_zero_status_is_visible_but_not_echoed(self):
        class Diagnostic(dm.Transport):
            def run(self, host, script):
                return super().run(host, "printf fixture-diagnostic >&2; :")
        snap = dm.build_snapshot(base_config(), Diagnostic(), NOW)
        table = dm.render_table(snap)
        for source in ("ledger", "activity"):
            self.assertIn("DOTS_ERROR " + source + " probe exit 0 (stderr)", table)
        self.assertNotIn("fixture-diagnostic", json.dumps(snap))


class TestEvidence(unittest.TestCase):
    def test_reference_shapes(self):
        refs, bare = dm.evidence_refs(
            "https://github.com/o/r/pull/17 @930b042b642946f8d3c5875c5df6d25905fe8288; "
            "https://github.com/o/r/issues/24#issuecomment-7086145047; "
            "https://github.com/o/r/commit/" + "b" * 40 + "; "
            "https://github.com/o/r/actions/runs/45068432009; "
            "https://github.com/o/r/blob/" + "c" * 40 + "/a/b.swift#L1-L2")
        kinds = [r["kind"] for r in refs]
        self.assertEqual(kinds, ["pull", "comment", "commit", "run", "commit"])
        self.assertEqual(len(bare), 1)

    def test_issue_comment_marker_must_be_in_the_fragment(self):
        gh = {"repos/o/r": ({"full_name": "o/r"}, None),
              "repos/o/r/issues/comments/7086145047": ({"id": 7086145047,
                  "html_url": "https://github.com/o/r/issues/24#issuecomment-7086145047"}, None)}
        resolver = dm.EvidenceResolver(base_config(), FakeTransport(gh=gh), NOW, [])
        for suffix, expected in (("issuecomment-1#2", "unresolved"),
                                 ("24#issuecomment-7086145047", "resolved")):
            with self.subTest(suffix=suffix):
                status, _, _ = dm.evidence_status("https://github.com/o/r/issues/" + suffix, resolver)
                self.assertEqual(status, expected)

    def test_search_url_is_a_repo_reference(self):
        refs, _ = dm.evidence_refs(
            "https://github.com/o/r/issues?q=is%3Aissue+is%3Aopen+label%3Arev-task")
        self.assertEqual(refs[0]["kind"], "repo")
        self.assertEqual(refs[0]["endpoint"], "repos/o/r")

    def test_pull_request_head_sha_is_proven_by_the_pull_request(self):
        gh = {"repos/o/r/pulls/17": ({"state": "open", "draft": False, "merged": False,
                                      "head": "9" * 40, "merge": None}, None)}
        resolver = dm.EvidenceResolver(base_config(), FakeTransport(gh=gh), NOW, [])
        status, detail, _ = dm.evidence_status(
            "https://github.com/o/r/pull/17 @%s" % ("9" * 40), resolver)
        self.assertEqual(status, "resolved", detail)

    def test_stale_head_is_detected(self):
        gh = {"repos/o/r/pulls/17": ({"state": "open", "draft": False, "merged": False,
                                      "head": "1" * 40, "merge": None}, None)}
        resolver = dm.EvidenceResolver(base_config(), FakeTransport(gh=gh), NOW, [])
        status, detail, _ = dm.evidence_status(
            "https://github.com/o/r/pull/17 @%s" % ("2" * 40), resolver)
        self.assertEqual(status, "stale")
        self.assertIn("head is", detail)

    def test_bare_sha_found_in_a_later_repository(self):
        sha = "d" * 40
        gh = {"repos/owner/repo/commits/%s" % sha: (None, "gh: No commit found for SHA (HTTP 422)"),
              "repos/other/repo/commits/%s" % sha: ({"sha": sha}, None)}
        resolver = dm.EvidenceResolver(base_config(repos=("owner/repo", "other/repo")),
                                       FakeTransport(gh=gh), NOW, [])
        status, detail, _ = dm.evidence_status("merged at %s" % sha, resolver)
        self.assertEqual(status, "resolved", detail)

    def test_unknown_sha_is_unresolved(self):
        resolver = dm.EvidenceResolver(base_config(), FakeTransport(), NOW, [])
        status, _, _ = dm.evidence_status("at %s" % ("e" * 40), resolver)
        self.assertEqual(status, "unresolved")

    def test_missing_evidence(self):
        resolver = dm.EvidenceResolver(base_config(), FakeTransport(), NOW, [])
        self.assertEqual(dm.evidence_status("", resolver)[0], "missing")

    def test_lookup_budget(self):
        config = base_config()
        config["github"]["max_lookups"] = 1
        resolver = dm.EvidenceResolver(config, FakeTransport(), NOW, [])
        dm.evidence_status("https://github.com/o/r/pull/1", resolver)
        status, detail, _ = dm.evidence_status("https://github.com/o/r/pull/2", resolver)
        self.assertEqual(status, "unknown")
        self.assertIn("budget", detail)


class TestWatchDedup(unittest.TestCase):
    def test_first_scan_reports_new_agent_then_nothing(self):
        snapshot, _, _ = snapshot_for({"DOT-A": {"writer.jsonl": record(minutes_ago=5)}},
                                      activity_text=log_line(2))
        previous = {"agents": {}, "activity": {}, "errors": set()}
        events, state = dm.diff_events(previous, snapshot)
        self.assertEqual([e["event"] for e in events], ["DOTS_NEW_AGENT"])
        events, _ = dm.diff_events(state, snapshot)
        self.assertEqual(events, [])

    def test_classification_change_emits_once(self):
        working, _, _ = snapshot_for({"DOT-A": {"writer.jsonl": record(minutes_ago=5)}},
                                     activity_text=log_line(2))
        stalled, _, _ = snapshot_for({"DOT-A": {"writer.jsonl": record(minutes_ago=45)}},
                                     activity_text=log_line(2))
        previous = {"agents": {}, "activity": {}, "errors": set()}
        _, state = dm.diff_events(previous, working)
        events, state2 = dm.diff_events(state, stalled)
        self.assertEqual([e["event"] for e in events], ["DOTS_STALLED"])
        self.assertEqual(events[0]["detail"]["from"], "WORKING")
        self.assertEqual(events[0]["dot"], "DOT-A")
        self.assertEqual(events[0]["agent"], "writer")
        again, _ = dm.diff_events(state2, stalled)
        self.assertEqual(again, [])

    def test_activity_transitions(self):
        idle, _, _ = snapshot_for({"DOT-A": {"writer.jsonl": record(minutes_ago=5)}},
                                  activity_text=log_line(40))
        active, _, _ = snapshot_for({"DOT-A": {"writer.jsonl": record(minutes_ago=5)}},
                                    activity_text=log_line(1))
        previous = {"agents": {}, "activity": {}, "errors": set()}
        _, state = dm.diff_events(previous, idle)
        events, state = dm.diff_events(state, active)
        self.assertIn("DOTS_ACTIVE", [e["event"] for e in events])
        events, _ = dm.diff_events(state, idle)
        self.assertIn("DOTS_IDLE", [e["event"] for e in events])

    def test_failed_activity_never_reports_quiet_or_idle(self):
        config = base_config(dots=("DOT-A", "DOT-B"), activity=[
            {"dot": "DOT-A", "host": "other-host", "path": "/app.log"}])
        files = {"DOT-A": {"writer.jsonl": record()}, "DOT-B": {}}
        working, _, _ = snapshot_for(files, activity_text=log_line(1), config=config)
        previous = {"agents": {}, "activity": {}, "errors": set()}
        _, prior_state = dm.diff_events(previous, working)
        for failure in ("exit 255: connection refused", "timed out after 5s", None):
            with self.subTest(failure=failure):
                transport = FakeTransport(files=files, activity_texts=[None],
                                          failures={"other-host": failure} if failure else {})
                failed = dm.build_snapshot(config, transport, NOW)
                table = dm.render_table(failed)
                self.assertIn("DOTS_ERROR activity", table)
                self.assertIn("DOT-A (account 17)  roster=?@? slots=0\n  activity unknown", table)
                self.assertIn("DOT-B (account 17)  roster=?@? slots=0\n  activity none configured", table)
                self.assertEqual(rows(failed)["writer"]["classification"], "ACTIVITY_UNKNOWN")
                self.assertIsNone(rows(failed)["writer"]["activity_since_record"])
                events, state = dm.diff_events(prior_state, failed)
                self.assertIn("DOTS_ERROR - - source=activity", "\n".join(map(dm.format_event, events)))
                self.assertFalse({"DOTS_IDLE", "DOTS_QUIET"} & {e["event"] for e in events})
                quiet, _, _ = snapshot_for(files, activity_text="", config=config)
                recovered, _ = dm.diff_events(state, quiet)
                self.assertIn("DOTS_IDLE", {e["event"] for e in recovered})

    def test_error_and_recovery_are_emitted_once(self):
        broken, _, _ = snapshot_for({"DOT-A": {"writer.jsonl": record()}},
                                    failures={"local": "exit 255: connection refused"})
        healthy, _, _ = snapshot_for({"DOT-A": {"writer.jsonl": record()}},
                                     activity_text=log_line(1))
        previous = {"agents": {}, "activity": {}, "errors": set()}
        events, state = dm.diff_events(previous, broken)
        self.assertIn("DOTS_ERROR", [e["event"] for e in events])
        again, state = dm.diff_events(state, broken)
        self.assertEqual([e["event"] for e in again], [])
        recovered, _ = dm.diff_events(state, healthy)
        self.assertIn("DOTS_RECOVERED", [e["event"] for e in recovered])

    def test_event_line_format(self):
        line = dm.format_event({"event": "DOTS_BLOCKED", "dot": "DOT-B",
                                "agent": "example-23-engine",
                                "detail": {"state": "blocked", "age": "16m",
                                           "task": "issue #23"}})
        self.assertTrue(line.startswith("DOTS_BLOCKED DOT-B example-23-engine "))
        self.assertIn('task="issue #23"', line)
        self.assertIn("age=16m", line)

    def test_table_contains_every_classification(self):
        snapshot, _, _ = snapshot_for({"DOT-A": {"writer.jsonl": record(minutes_ago=5)}},
                                      activity_text=log_line(1))
        table = dm.render_table(snapshot)
        self.assertIn("WORKING", table)
        self.assertIn("activity local", table)
        self.assertIn("writer", table)


class TestDaemonHealthStartChurnAndLargeRoster(unittest.TestCase):
    def test_large_roster_parses_within_cap_and_oversized_reports_explicit_error(self):
        big_actors = [
            {"agent": f"a-{i}", "occupies_slot": True, "slot_state": "working", "pad": "x" * 280}
            for i in range(900)
        ]
        roster_big = {"updated_at": dm.iso(NOW), "slots_total": 900, "slots_unassigned": 1, "actors": big_actors}
        big_bytes = len(json.dumps(roster_big).encode("utf-8"))
        self.assertGreater(big_bytes, 262144)
        self.assertLess(big_bytes, 1048576)

        cfg = base_config()
        cfg["limits"]["roster_max_bytes"] = 1048576
        snapshot, _, errors = snapshot_for({"DOT-A": {"a-0.jsonl": record(agent="a-0")}},
                                           activity_text=log_line(1), roster=roster_big, config=cfg)
        self.assertFalse(any(e.get("source") == "roster" for e in errors), errors)
        self.assertEqual(snapshot["dots"]["DOT-A"]["roster"]["slots"], 900)

        cfg_small = base_config()
        cfg_small["limits"]["roster_max_bytes"] = 2048
        snapshot2, _, errors2 = snapshot_for({"DOT-A": {"a-0.jsonl": record(agent="a-0")}},
                                             activity_text=log_line(1), roster=roster_big, config=cfg_small)
        roster_errs = [e["detail"] for e in errors2 if e.get("source") == "roster"]
        self.assertTrue(roster_errs and "exceeds 2048 bytes" in roster_errs[0], roster_errs)
        self.assertNotIn("not JSON", " ".join(roster_errs))
        self.assertEqual(snapshot2["dots"]["DOT-A"]["roster"]["slots"], 0)

    def test_daemon_health_script_detection_false_positive_filter_and_events(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = os.path.join(tmp, "wgpt data")
            sess_dir = os.path.join(data_dir, "sessions", "s1")
            os.makedirs(sess_dir, exist_ok=True)
            ev_path = os.path.join(sess_dir, "events.jsonl")

            # Use current UTC timestamps so both POSIX find -mmin and _analyze_daemon_session_text accept them.
            now_dt = dm.utcnow()
            now_s = dm.iso(now_dt)
            real_rejection = (
                "Rejected exec call: `cmd`: CreateProcess { message: "
                '"too many retained terminal sessions (limit 64); close one before starting another" }'
            )
            fake_grep_ok = {
                "ts": now_s,
                "type": "tool_result",
                "call": {
                    "outcome": "ok",
                    "result": {"text": "grep match:\n" + real_rejection},
                },
            }
            benign_false = {"ts": now_s, "type": "status", "chat_error": False}
            real_limit = {
                "ts": now_s,
                "type": "tool_result",
                "call": {
                    "outcome": "tool_rejected",
                    "result": {"text": real_rejection},
                },
            }
            real_chat_err = {"ts": now_s, "type": "chat_error", "message": "upstream 502"}

            Path(ev_path).write_text(
                "\n".join(json.dumps(x) for x in (fake_grep_ok, benign_false)) + "\n",
                encoding="utf-8",
            )
            nonce = dm.new_nonce()
            script = dm.daemon_health_script([data_dir], 65536, 10, 30, nonce)
            sh_check = subprocess.run(["/bin/sh", "-n"], input=script, text=True, capture_output=True)
            self.assertEqual(sh_check.returncode, 0, sh_check.stderr)

            class LocalOnlyTransport(dm.Transport):
                def run(self, host, sc):
                    if "==DIR " in sc or "DOTS_WORK_PROBE" in sc:
                        return super().run("local", sc)
                    if "==DOT " in sc:
                        return ledger_dump({"DOT-A": {"writer.jsonl": record(minutes_ago=5)}}, nonce=NONCE_RE.search(sc).group(1)), None
                    return activity_dump([log_line(1)], nonce=NONCE_RE.search(sc).group(1)), None

            cfg = base_config()
            cfg["activity"] = [{"dot": "DOT-A", "host": "local", "label": "osaka\nbad", "path": os.path.join(data_dir, "app.log")}]
            cfg["daemon_health"] = {"enabled": True, "window_minutes": 30, "max_session_files": 10, "tail_bytes": 65536}
            tr = LocalOnlyTransport()

            # 1) Benign chat_error: false and outcome="ok" quoting the rejection must NOT trigger alerts.
            snap_clean = dm.build_snapshot(cfg, tr, now_dt, [])
            dh_clean = snap_clean["dots"]["DOT-A"]["daemon_health"]["osaka\nbad"]
            self.assertEqual(dh_clean["sessions_scanned"], 1)
            self.assertEqual(dh_clean["retained_limit_hits"], 0)
            self.assertEqual(dh_clean["chat_error_hits"], 0)

            # 2) Appending real tool_rejected limit + real chat_error triggers ALERT + events once.
            with open(ev_path, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(real_limit) + "\n")
                fh.write(json.dumps(real_chat_err) + "\n")
            prev = {"agents": {}, "activity": {}, "errors": set(), "daemon_health": {}}
            snap_bad = dm.build_snapshot(cfg, tr, now_dt, [])
            dh_bad = snap_bad["dots"]["DOT-A"]["daemon_health"]["osaka\nbad"]
            self.assertEqual(dh_bad["retained_limit_hits"], 1)
            self.assertEqual(dh_bad["retained_limit"], 64)
            self.assertEqual(dh_bad["chat_error_hits"], 1)

            table = dm.render_table(snap_bad)
            self.assertIn("ALERT daemon osaka bad", table)
            self.assertIn("retained_limit_hits=1 limit=64 chat_errors=1", table)

            evs1, st1 = dm.diff_events(prev, snap_bad)
            ev_names1 = [e["event"] for e in evs1]
            self.assertIn("DOTS_DAEMON_LIMIT", ev_names1)
            self.assertIn("DOTS_CHAT_ERROR", ev_names1)

            evs_dup, st2 = dm.diff_events(st1, snap_bad)
            self.assertEqual([e["event"] for e in evs_dup], [])

            # 3) Clearing errors triggers DOTS_DAEMON_RECOVERED.
            Path(ev_path).write_text(json.dumps(benign_false) + "\n", encoding="utf-8")
            snap_rec = dm.build_snapshot(cfg, tr, now_dt, [])
            evs_rec, _ = dm.diff_events(st2, snap_rec)
            self.assertIn("DOTS_DAEMON_RECOVERED", [e["event"] for e in evs_rec])

    def test_start_churn_detection_render_and_diff_event(self):
        churn_lines = "\n".join([
            record(agent="churner", minutes_ago=25, state="start", task="t1"),
            record(agent="churner", minutes_ago=18, state="start", task="t2"),
            record(agent="churner", minutes_ago=10, state="start", task="t3"),
        ])
        healthy_lines = "\n".join([
            record(agent="healthy", minutes_ago=25, state="start", task="h1"),
            record(agent="healthy", minutes_ago=15, state="step", task="h1"),
            record(agent="healthy", minutes_ago=5, state="start", task="h2"),
        ])
        snap, _, _ = snapshot_for(
            {"DOT-A": {"churner.jsonl": churn_lines, "healthy.jsonl": healthy_lines}},
            activity_text=log_line(1),
        )
        r = rows(snap)
        self.assertTrue(r["churner"]["start_churn"])
        self.assertFalse(r["healthy"]["start_churn"])
        table = dm.render_table(snap)
        self.assertIn("warn: START-CHURN", table)

        prev = {"agents": {}, "activity": {}, "errors": set(), "daemon_health": {}}
        evs, st = dm.diff_events(prev, snap)
        self.assertEqual([e["agent"] for e in evs if e["event"] == "DOTS_START_CHURN"], ["churner"])
        evs2, _ = dm.diff_events(st, snap)
        self.assertFalse(any(e["event"] == "DOTS_START_CHURN" for e in evs2))

    def test_daemon_health_exact_sessions_dir_truncation_and_transient_carryforward(self):
        now_dt = datetime(2026, 11, 22, 10, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as tmp:
            sess_root = os.path.join(tmp, "custom_sessions")
            for idx in range(3):
                sdir = os.path.join(sess_root, "sess-%d" % idx)
                os.makedirs(sdir, exist_ok=True)
                p = os.path.join(sdir, "events.jsonl")
                # Also make one session file unreadable on non-root, or exercise chat-message false-positive ignore
                if idx == 0:
                    line = json.dumps({"ts": dm.iso(now_dt), "type": "response_item", "payload": {
                        "type": "message",
                        "content": "too many retained terminal sessions (limit 64); close one before starting another",
                    }})
                    Path(p).write_text(line + "\n", encoding="utf-8")
                else:
                    Path(p).write_text(json.dumps({
                        "ts": dm.iso(now_dt), "type": "tool_result",
                        "call": {"outcome": "tool_rejected",
                                 "result": {"text": '`: CreateProcess { message: "too many retained terminal sessions (limit 64); close one before starting another" }'}},
                    }) + "\n", encoding="utf-8")

            class LocalTransport(dm.Transport):
                def run(self, host, sc):
                    if "==DIR " in sc or "DOTS_WORK_PROBE" in sc:
                        return super().run("local", sc)
                    if "==DOT " in sc:
                        return ledger_dump({"DOT-A": {"writer.jsonl": record(minutes_ago=5)}}, nonce=NONCE_RE.search(sc).group(1)), None
                    return activity_dump([log_line(1)], nonce=NONCE_RE.search(sc).group(1)), None

            cfg = base_config()
            cfg["activity"] = [{
                "dot": "DOT-A", "host": "local",
                "label": "act\x1b[31m\nlab",
                "path": os.path.join(tmp, "app.log"),
                "sessions_dir": sess_root,
            }]
            # Clamp check: tail_bytes=0 / max_session_files=0 still emit safe positive script bounds
            clamped_sh = dm.daemon_health_script([tmp], 0, 0, 0, dm.new_nonce())
            self.assertIn('[ "$n" -le 1 ]', clamped_sh)
            self.assertIn("limit=${4:-1}", clamped_sh)
            self.assertIn("-mmin -1", clamped_sh)
            # Clamp max_session_files=2 with normal tail_bytes so 3 session dirs triggers truncated_scan + reads events
            cfg["daemon_health"] = {"enabled": True, "window_minutes": 30, "max_session_files": 2, "tail_bytes": 65536}
            errs = []
            snap = dm.build_snapshot(cfg, LocalTransport(), now_dt, errs)
            dh = snap["dots"]["DOT-A"]["daemon_health"]["act\x1b[31m\nlab"]
            self.assertTrue(dh["truncated_scan"])
            table = dm.render_table(snap)
            self.assertIn("ALERT daemon act lab", table)
            self.assertIn("(truncated >max_files)", table)
            self.assertNotIn("\x1b[31m", table)

            # evidence_refs must reject '..' traversal segments
            bad_refs1, _ = dm.evidence_refs("https://github.com/owner/../commits/abc1234")
            self.assertEqual([r["kind"] for r in bad_refs1], ["invalid"])
            bad_refs2, _ = dm.evidence_refs("https://github.com/owner/repo/commit/..")
            self.assertEqual([r["kind"] for r in bad_refs2], ["invalid"])

            # diff_events preserves previous["daemon_health"] when transient daemon_health error occurs
            evs1, st1 = dm.diff_events({"agents": {}, "activity": {}, "errors": set(), "daemon_health": {}}, snap)
            self.assertIn("DOTS_DAEMON_LIMIT", [e["event"] for e in evs1])
            transient_snap = {
                "generated_at": dm.iso(now_dt),
                "errors": [{"source": "daemon_health", "host": "local", "detail": "ssh timeout"}],
                "dots": {
                    "DOT-A": {
                        "agents": snap["dots"]["DOT-A"]["agents"],
                        "activity": {},
                        "daemon_health": {},
                    }
                },
            }
            evs2, st2 = dm.diff_events(st1, transient_snap)
            self.assertFalse(any(e["event"] == "DOTS_DAEMON_RECOVERED" for e in evs2))
            self.assertIn(("DOT-A", "act\x1b[31m\nlab"), st2["daemon_health"])

            # Empty activity[] still honors daemon_health.sessions_dir and partial error carries forward failing host only
            cfg_empty_act = base_config()
            cfg_empty_act["activity"] = []
            cfg_empty_act["daemon_health"] = {
                "enabled": True, "sessions_dir": sess_root,
                "window_minutes": 30, "max_session_files": 20, "tail_bytes": 65536,
            }
            snap_empty = dm.build_snapshot(cfg_empty_act, LocalTransport(), now_dt, [])
            self.assertIn("local-sessions", snap_empty["dots"]["DOT-A"]["daemon_health"])

            prev_multi = {
                "agents": {}, "activity": {}, "errors": set(),
                "daemon_health": {
                    ("DOT-A", "h1"): {"retained": True, "chat": False},
                    ("DOT-A", "h2"): {"retained": True, "chat": False},
                },
            }
            partial_snap = {
                "generated_at": dm.iso(now_dt),
                "errors": [{"source": "daemon_health", "host": "h2", "detail": "ssh timeout"}],
                "dots": {
                    "DOT-A": {
                        "agents": {},
                        "activity": {},
                        "daemon_health": {
                            "h1": {"retained_limit_hits": 0, "chat_error_hits": 0},
                        },
                    }
                },
            }
            evs_m, st_m = dm.diff_events(prev_multi, partial_snap)
            rec = [e for e in evs_m if e["event"] == "DOTS_DAEMON_RECOVERED"]
            self.assertEqual([e["detail"]["source"] for e in rec], ["h1"])
            self.assertIn(("DOT-A", "h2"), st_m["daemon_health"])

            # load_config clamps non-positive thresholds.stall_minutes to >= 1
            bad_cfg_path = os.path.join(tmp, "stall_zero.json")
            Path(bad_cfg_path).write_text(json.dumps({"thresholds": {"stall_minutes": 0}}) + "\n", encoding="utf-8")
            loaded_zero = dm.load_config(bad_cfg_path)
            self.assertEqual(loaded_zero["thresholds"]["stall_minutes"], 1)


# Shapes observed read-only on the production daemon host (web-gpt-agent work.sqlite, schema
# migrations 1-6) and in a Dots ops base (loops/<DOT>/<track>.state.json written by dots.py).
WORKS_DDL = """
CREATE TABLE works (
  work_id TEXT PRIMARY KEY, title TEXT NOT NULL, goal TEXT NOT NULL, project_path TEXT NOT NULL,
  project_name TEXT, base_commit TEXT, integration_branch TEXT, integration_worktree TEXT,
  status TEXT NOT NULL, desired_state TEXT, prime_agent_id TEXT, prime_session_id TEXT, model TEXT,
  reasoning TEXT, max_workers INTEGER NOT NULL, revision INTEGER NOT NULL DEFAULT 0, blocker_json TEXT,
  checkpoint_json TEXT, integration_intent_json TEXT, created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL, predecessor_work_id TEXT, successor_work_id TEXT);
CREATE TABLE work_agents (
  agent_id TEXT PRIMARY KEY, work_id TEXT NOT NULL REFERENCES works(work_id) ON DELETE CASCADE,
  parent_id TEXT, role TEXT NOT NULL, label TEXT NOT NULL, state TEXT NOT NULL, session_id TEXT,
  conversation_id TEXT, generation INTEGER NOT NULL DEFAULT 0, worktree_path TEXT, branch TEXT,
  base_commit TEXT, model TEXT, reasoning TEXT, result_ref TEXT, checkpoint_ref TEXT,
  recovery_json TEXT, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL);
"""
STUCK_WORK_ID = "f9971d1c-ccee-4703-8c51-c9563f02f15a"


def epoch_ms(dt):
    return int(dt.timestamp() * 1000)


def add_work(con, work_id, status, updated, blocker=None, desired_state=None, successor=None, prime_state=None):
    con.execute(
        "INSERT INTO works (work_id, title, goal, project_path, status, desired_state, max_workers, revision,"
        " blocker_json, created_at, updated_at, successor_work_id) VALUES (?, ?, 'goal', '/p', ?, ?, 4, 1, ?, ?, ?, ?)",
        (work_id, "title " + work_id[:8], status, desired_state, json.dumps(blocker) if blocker else None,
         epoch_ms(updated) - 1000, epoch_ms(updated), successor))
    if prime_state:
        con.execute("INSERT INTO work_agents (agent_id, work_id, role, label, state, created_at, updated_at)"
                    " VALUES (?, ?, 'prime', 'prime', ?, 0, 0)", ("a-" + work_id, work_id, prime_state))


def make_work_db(data_dir, fill, journal="delete"):
    os.makedirs(data_dir, exist_ok=True)
    con = sqlite3.connect(os.path.join(data_dir, "work.sqlite"))
    con.execute("PRAGMA journal_mode=%s" % journal)
    con.executescript(WORKS_DDL)
    fill(con)
    con.commit()
    return con


class ProbeTransport(dm.Transport):
    """Runs the daemon probes on the real local shell; serves the ledger and activity from fixtures."""

    def __init__(self, files=None):
        super().__init__(10, 10)
        self.files = files if files is not None else {"DOT-A": {"writer.jsonl": record(minutes_ago=5)}}

    def run(self, host, script):
        if "DOTS_WORK_PROBE" in script or "==DIR " in script:
            return super().run("local", script)
        nonce = NONCE_RE.search(script).group(1)
        if "==DOT " in script:
            return ledger_dump(self.files, nonce=nonce), None
        return activity_dump([log_line(1)], nonce=nonce), None


def work_config(data_dir, **thresholds):
    cfg = base_config(activity=[{"dot": "DOT-A", "host": "local", "label": "rev18",
                                 "path": os.path.join(data_dir, "app.log")}], enabled=False)
    cfg["daemon_health"] = {"enabled": True, "window_minutes": 30, "max_session_files": 5, "tail_bytes": 65536}
    cfg["thresholds"].update(thresholds)
    return cfg


def stuck_errors(errors):
    return [e for e in errors if e["source"] in ("stuck_work", "loops")]


class TestStuckDaemonWork(unittest.TestCase):
    def test_blocked_and_stalled_works_are_reported_once_and_cleared(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = os.path.join(tmp, "wgpt data")
            blocked_at = NOW - timedelta(days=4, hours=14)

            def fill(con):
                add_work(con, STUCK_WORK_ID, "blocked", blocked_at, prime_state="pending",
                         blocker={"code": "PRIME_LAUNCH_FAILED", "detail": "no delivery path is installed",
                                  "at": epoch_ms(blocked_at)})
                add_work(con, "w-stalled-start", "starting", NOW - timedelta(hours=2))
                # Not stuck: freshly blocked, working, finished, replaced, or already told to cancel.
                add_work(con, "w-fresh-block", "blocked", NOW - timedelta(minutes=5),
                         blocker={"code": "HOST_STOPPED", "detail": "x", "at": epoch_ms(NOW - timedelta(minutes=5))})
                add_work(con, "w-running", "running", NOW - timedelta(days=3), prime_state="running")
                add_work(con, "w-done", "completed", NOW - timedelta(days=3))
                add_work(con, "w-replaced", "blocked", NOW - timedelta(days=3), successor="w-next",
                         blocker={"code": "RESUME_FAILED", "detail": "x", "at": epoch_ms(NOW - timedelta(days=3))})
                add_work(con, "w-cancelling", "blocked", NOW - timedelta(days=3), desired_state="cancelled",
                         blocker={"code": "DRAIN_FAILED", "detail": "x", "at": epoch_ms(NOW - timedelta(days=3))})

            make_work_db(data_dir, fill).close()
            db = os.path.join(data_dir, "work.sqlite")
            before = (Path(db).read_bytes(), sorted(os.listdir(data_dir)))
            cfg = work_config(data_dir)
            errors = []
            snap = dm.build_snapshot(cfg, ProbeTransport(), NOW, errors)
            self.assertEqual((Path(db).read_bytes(), sorted(os.listdir(data_dir))), before,
                             "the probe must not write to or create files beside the database")
            self.assertEqual(stuck_errors(errors), [])
            dot = snap["dots"]["DOT-A"]
            self.assertEqual([f["id"] for f in dot["stuck"]], [STUCK_WORK_ID, "w-stalled-start"])
            self.assertEqual(dot["stuck_checked"]["daemon_work"], True)
            self.assertEqual(dot["stuck_sources"][0]["state"], "ok")
            work = dot["stuck"][0]
            self.assertEqual((work["kind"], work["state"], work["code"], work["since"], work["source"]),
                             ("daemon_work", "blocked", "PRIME_LAUNCH_FAILED", dm.iso(blocked_at), "rev18"))
            self.assertIn("no delivery path is installed", work["detail"])
            self.assertIn("prime agent pending", work["detail"])
            self.assertEqual(work["action"], "wgpt work resume %s --data-dir %s" % (STUCK_WORK_ID, shlex.quote(data_dir)))
            self.assertEqual(dot["stuck"][1]["state"], "starting")
            self.assertIn("STUCK DOT-A daemon work %s" % STUCK_WORK_ID, dm.render_table(snap))
            json.loads(dm.render_json(snap))

            events, state = dm.diff_events({"agents": {}, "activity": {}, "errors": set()}, snap)
            stuck_lines = [dm.format_event(e) for e in events if e["event"] == "DOTS_STUCK"]
            self.assertEqual(len(stuck_lines), 2)
            self.assertTrue(stuck_lines[0].startswith("DOTS_STUCK DOT-A - kind=daemon_work id=%s" % STUCK_WORK_ID))
            self.assertIn("action=", stuck_lines[0])
            json.dumps(state["stuck"])  # plain JSON, so a caller can persist it as is
            again, state = dm.diff_events(state, dm.build_snapshot(cfg, ProbeTransport(), NOW, []))
            self.assertEqual([e for e in again if e["event"].startswith("DOTS_") and "STUCK" in e["event"]], [])

            con = sqlite3.connect(db)
            con.execute("UPDATE works SET status = 'running', blocker_json = NULL WHERE work_id = ?", (STUCK_WORK_ID,))
            con.commit()
            con.close()
            cleared, _ = dm.diff_events(state, dm.build_snapshot(cfg, ProbeTransport(), NOW, []))
            self.assertEqual([(e["event"], e["detail"]["id"]) for e in cleared if "STUCK" in e["event"]],
                             [("DOTS_UNSTUCK", STUCK_WORK_ID)])

    def test_live_wal_database_is_read_before_any_checkpoint(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = os.path.join(tmp, "data")
            con = make_work_db(data_dir, lambda c: None, journal="wal")
            con.execute("PRAGMA wal_autocheckpoint=0")
            add_work(con, STUCK_WORK_ID, "blocked", NOW - timedelta(days=1),
                     blocker={"code": "AUTH_REQUIRED", "detail": "sign in", "at": epoch_ms(NOW - timedelta(days=1))})
            con.commit()
            try:
                errors = []
                snap = dm.build_snapshot(work_config(data_dir), ProbeTransport(), NOW, errors)
            finally:
                con.close()
            self.assertEqual(stuck_errors(errors), [])
            [work] = snap["dots"]["DOT-A"]["stuck"]
            self.assertEqual(work["id"], STUCK_WORK_ID)
            self.assertTrue(work["action"].startswith("sign in to ChatGPT in the daemon's browser, then wgpt work resume"))

    def test_threshold_comes_from_config(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = os.path.join(tmp, "data")
            make_work_db(data_dir, lambda c: add_work(c, "w-starting", "starting", NOW - timedelta(minutes=45))).close()
            snap = dm.build_snapshot(work_config(data_dir), ProbeTransport(), NOW, [])
            self.assertEqual([f["id"] for f in snap["dots"]["DOT-A"]["stuck"]], ["w-starting"])
            snap = dm.build_snapshot(work_config(data_dir, stuck_work_minutes=60), ProbeTransport(), NOW, [])
            self.assertEqual(snap["dots"]["DOT-A"]["stuck"], [])

    def test_absent_store_is_quiet_unless_configured_and_unreadable_one_is_reported(self):
        with tempfile.TemporaryDirectory() as tmp:
            no_db = os.path.join(tmp, "fresh")
            os.makedirs(no_db)
            gone = os.path.join(tmp, "gone")
            # A daemon that never recorded a work, or a data dir only derived from the
            # activity log path that does not exist: nothing is stuck and nothing is wrong.
            for data_dir, state in ((no_db, "no_works_db"), (gone, "no_data_dir")):
                errors = []
                snap = dm.build_snapshot(work_config(data_dir), ProbeTransport(), NOW, errors)
                self.assertEqual(stuck_errors(errors), [])
                self.assertEqual(snap["dots"]["DOT-A"]["stuck"], [])
                self.assertEqual(snap["dots"]["DOT-A"]["stuck_sources"][0]["state"], state)
                self.assertTrue(snap["dots"]["DOT-A"]["stuck_checked"]["daemon_work"])

            corrupt = os.path.join(tmp, "corrupt")
            os.makedirs(corrupt)
            Path(corrupt, "work.sqlite").write_bytes(b"this is not a database" * 100)
            configured_gone = work_config(gone)
            configured_gone["daemon_health"]["data_dir"] = gone
            for cfg, expected in ((work_config(corrupt), "work.sqlite unreadable"),
                                  (configured_gone, "data dir missing")):
                errors = []
                snap = dm.build_snapshot(cfg, ProbeTransport(), NOW, errors)
                details = [e["detail"] for e in stuck_errors(errors)]
                self.assertEqual(len(details), 1, details)
                self.assertIn(expected, details[0])
                self.assertEqual(snap["dots"]["DOT-A"]["stuck_sources"][0]["state"], "unread")
                self.assertFalse(snap["dots"]["DOT-A"]["stuck_checked"]["daemon_work"])

    def test_unread_source_keeps_earlier_findings_instead_of_clearing(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = os.path.join(tmp, "data")
            make_work_db(data_dir, lambda c: add_work(c, STUCK_WORK_ID, "starting", NOW - timedelta(hours=3))).close()
            cfg = work_config(data_dir)
            _, state = dm.diff_events({"agents": {}, "activity": {}, "errors": set()},
                                      dm.build_snapshot(cfg, ProbeTransport(), NOW, []))
            os.unlink(os.path.join(data_dir, "work.sqlite"))
            Path(data_dir, "work.sqlite").write_bytes(b"garbage" * 200)
            events, state = dm.diff_events(state, dm.build_snapshot(cfg, ProbeTransport(), NOW, []))
            self.assertFalse(any(e["event"] == "DOTS_UNSTUCK" for e in events))
            self.assertIn("DOT-A\tdaemon_work\t%s" % STUCK_WORK_ID, state["stuck"])


def loop_state(blocked=(), queue=(), done=(), goal_complete=False):
    return {"v": 1, "paused": False, "pause_reason": None, "goal_complete": goal_complete, "active": None,
            "queue": list(queue), "done": list(done), "blocked": list(blocked), "consecutive_blocks": 1,
            "false_refusal_counts": {}, "agent_profile_seen": {}, "agent_profile_acked": {},
            "last_activity_at": stamp(60), "last_agent": "REV"}


def loop_item(item_id, title, key=None, blocked_minutes_ago=None, hard_stop=True, priority=3):
    item = {"id": item_id, "key": key or re.sub(r"\s+", " ", title.strip().lower()), "title": title,
            "brief": title, "refs": [], "priority": priority, "from_track": None,
            "created_at": stamp(60 * 24 * 7), "progress": [], "claimed_by": "REV", "claimed_at": stamp(60 * 24 * 7)}
    if blocked_minutes_ago is not None:
        item.update({"blocked_by": "REV", "blocked_at": stamp(blocked_minutes_ago),
                     "reason": "owner asked to stop; wait for an explicit resume", "hard_stop": hard_stop})
    return item


class TestStuckLoopItems(unittest.TestCase):
    def ops_base(self, tmp, states):
        base = os.path.join(tmp, "ops base")
        os.makedirs(os.path.join(base, "live", "DOT-A"))
        Path(base, "live", "DOT-A", "writer.jsonl").write_text(record(minutes_ago=5) + "\n", encoding="utf-8")
        loops = os.path.join(base, "loops", "DOT-A")
        os.makedirs(loops)
        for track, doc in states.items():
            text = doc if isinstance(doc, str) else json.dumps(doc, ensure_ascii=False, indent=1)
            Path(loops, track + ".state.json").write_text(text, encoding="utf-8")
        return base

    def snap(self, base, errors=None, **thresholds):
        cfg = base_config(activity=[], enabled=False)
        cfg["ledger"]["root"] = os.path.join(base, "live")
        cfg["thresholds"].update(thresholds)
        return dm.build_snapshot(cfg, dm.Transport(10, 10), NOW, [] if errors is None else errors)

    def test_long_blocked_item_is_reported_and_requeue_action_clears_it(self):
        old = loop_item("l-20261128T124937Z-0c12", "커버리지 표 갱신: #41 등록", blocked_minutes_ago=6 * 24 * 60)
        fresh = loop_item("l-20261122T213000Z-aaaa", "fresh park", blocked_minutes_ago=10, hard_stop=False)
        requeued = loop_item("l-20261128T130302Z-9f0d", "차이 렌즈", key="quota-gap-lens", blocked_minutes_ago=5000)
        again = loop_item("l-20261128T132701Z-d4bd", "차이 렌즈 재개", key="quota-gap-lens")
        closed = loop_item("l-20261120T000000Z-bbbb", "closed goal", blocked_minutes_ago=5000)
        with tempfile.TemporaryDirectory() as tmp:
            base = self.ops_base(tmp, {
                "yomanchi-theme": loop_state(blocked=[old, fresh, requeued], queue=[again]),
                "finished": loop_state(blocked=[closed], goal_complete=True),
            })
            errors = []
            snap = self.snap(base, errors)
            self.assertEqual(stuck_errors(errors), [])
            dot = snap["dots"]["DOT-A"]
            self.assertTrue(dot["stuck_checked"]["loop_item"])
            [item] = dot["stuck"]
            self.assertEqual((item["kind"], item["id"], item["source"], item["state"], item["code"], item["since"]),
                             ("loop_item", old["id"], "yomanchi-theme", "blocked", "hard_stop", old["blocked_at"]))
            self.assertIn("STUCK DOT-A loop yomanchi-theme item %s" % old["id"], dm.render_table(snap))
            events, state = dm.diff_events({"agents": {}, "activity": {}, "errors": set()}, snap)
            self.assertEqual([e["detail"]["id"] for e in events if e["event"] == "DOTS_STUCK"], [old["id"]])

            # The action is a real dots.py command: run it against this ops base.
            command = item["action"].split("re-queue it: ", 1)[1]
            Path(base, "loops", "DOT-A", "yomanchi-theme.contract.json").write_text(json.dumps(
                {"v": 1, "dot": "DOT-A", "track": "yomanchi-theme", "project": "example"}), encoding="utf-8")
            # Run it on the interpreter under test, with the auto-update off: python3 from PATH would
            # be another interpreter, and dots.py would otherwise ask api.github.com for a release.
            argv = shlex.split(command)
            env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
            while "=" in argv[0]:
                key, value = argv.pop(0).split("=", 1)
                env[key] = value
            self.assertEqual(argv[:2], ["python3", "dots.py"])
            env["DOTS_AUTO_UPDATE"] = "0"
            run = subprocess.run([sys.executable, "-B"] + argv[1:], cwd=os.path.dirname(os.path.abspath(dm.__file__)),
                                 env=env, capture_output=True, text=True, timeout=60)
            self.assertEqual(run.returncode, 0, run.stderr)
            self.assertIn("LOOP_ENQUEUED", run.stdout)
            cleared, _ = dm.diff_events(state, self.snap(base))
            self.assertEqual([(e["event"], e["detail"]["id"]) for e in cleared if "STUCK" in e["event"]],
                             [("DOTS_UNSTUCK", old["id"])])

    def test_threshold_and_unreadable_state_files(self):
        item = loop_item("l-20261122T000000Z-cccc", "parked this morning", blocked_minutes_ago=21 * 60)
        with tempfile.TemporaryDirectory() as tmp:
            base = self.ops_base(tmp, {"t1": loop_state(blocked=[item]), "broken": "{not json"})
            errors = []
            snap = self.snap(base, errors)
            self.assertEqual(snap["dots"]["DOT-A"]["stuck"], [])  # 21h is under the one-day default
            self.assertEqual([e["detail"] for e in stuck_errors(errors)],
                             ["DOT-A: loop broken state is not a JSON object"])
            self.assertFalse(snap["dots"]["DOT-A"]["stuck_checked"]["loop_item"])
            snap = self.snap(base, loop_blocked_minutes=600)
            self.assertEqual([f["id"] for f in snap["dots"]["DOT-A"]["stuck"]], [item["id"]])

    def test_state_between_one_and_sixteen_mib_is_read(self):
        # dots.py reads a loop state up to 16 MiB; the monitor must list its blocked items, not error.
        item = loop_item("l-20261120T000000Z-dddd", "parked long ago", blocked_minutes_ago=5000)
        done = [loop_item("l-20261101T000000Z-%04d" % n, "x" * 600) for n in range(3000)]
        with tempfile.TemporaryDirectory() as tmp:
            base = self.ops_base(tmp, {"long-track": loop_state(blocked=[item], done=done)})
            size = os.path.getsize(os.path.join(base, "loops", "DOT-A", "long-track.state.json"))
            self.assertGreater(size, 1024 * 1024)
            self.assertLess(size, 16 * 1024 * 1024)
            errors = []
            snap = self.snap(base, errors)
            self.assertEqual(stuck_errors(errors), [])
            self.assertEqual([f["id"] for f in snap["dots"]["DOT-A"]["stuck"]], [item["id"]])

    def test_dot_without_loops_folder_is_not_an_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = self.ops_base(tmp, {})
            os.rmdir(os.path.join(base, "loops", "DOT-A"))
            errors = []
            snap = self.snap(base, errors)
            self.assertEqual(errors, [])
            self.assertEqual(snap["dots"]["DOT-A"]["stuck"], [])
            self.assertTrue(snap["dots"]["DOT-A"]["stuck_checked"]["loop_item"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
