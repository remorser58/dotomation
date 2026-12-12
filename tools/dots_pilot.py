#!/usr/bin/env python3
"""Zero-AI-token, Python 3.9+ stdlib-only single-repo bootstrap & pilot for dotomation.

Replaces external LLM-backed coordinator daemons with deterministic local orchestration:
- Initializes owner-private pilot state (~/.dotomation-pilot, 0700/0600 + flock).
- Seeds Mode 1 multi-track loop contracts (`dots.py loop init`) from built-in presets
  (`generic`, `research-3track`, `ux-ui-impl-3track`) or a JSON template.
- Runs single-instance `dots.py watch` cycles authenticated via per-run cryptographic nonces,
  monitors `dots_monitor` + daemon health (retained terminal sessions, start churn),
  optionally heals an exhausted daemon unit behind an explicit opt-in cooldown guard,
  and dispatches wake/notify actions over pluggable transports (`stdout|command|aside`, `webhook`).
- Prints launchd/systemd templates (`render-service`) on demand without installing services.
"""

import os
import sys

_TOOL_DIR = os.path.dirname(os.path.abspath(__file__))
if __name__ == "__main__" and not sys.flags.isolated and sys.path:
    if os.path.abspath(sys.path[0] or ".") == _TOOL_DIR:
        sys.path.pop(0)

import argparse
import base64
import contextlib
import datetime
import fcntl
import hashlib
import hmac
import ipaddress
import json
import pathlib
import re
import secrets
import shlex
import shutil
import signal
import socket
import sqlite3
import stat
import subprocess
import tempfile
import time
import types
import urllib.error
import urllib.parse
import urllib.request
from xml.sax.saxutils import escape as xml_escape

VERSION = "1.7.1"
DEFAULT_IDLE_MAX_AGE_MIN = 1440
WGPT_MAX_INSTRUCTIONS_CHARS = 3800

TOKEN_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")
UNIT_LABEL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")
ENV_NAME_RE = re.compile(r"^[A-Z_][A-Z0-9_]{0,63}\Z")
HEX64_RE = re.compile(r"^[0-9a-f]{64}\Z")
ASIDE_URL_RE = re.compile(r"^https://chatgpt\.com/dots/[A-Za-z0-9._/?=&%-]+\Z")
PLACEHOLDER_RE = re.compile(r"\{(dot|agent|project|id|why|lanes|track|task|age|text|reason)\}")

_TERM_CTRL_RE = re.compile(
    r"\x1b\[[0-?]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)|\x1b[@-Z\\-_]|[\x00-\x08\x0b\x0c\x0e-\x1f\x7f\x9b]"
)
_PEM_BEGIN_RE = re.compile(r"-----BEGIN [A-Z0-9 ]{0,40}(?:PRIVATE KEY|PGP PRIVATE KEY BLOCK)-----")
_PEM_END_RE = re.compile(r"-----END [A-Z0-9 ]{0,40}(?:PRIVATE KEY|PGP PRIVATE KEY BLOCK)-----")
_PEM_HEADER_LINE_RE = re.compile(r"^[ \t]*[A-Za-z0-9-]+:[ \t][^\r\n]*[ \t]*$")
_PEM_B64_LINE_RE = re.compile(r"^[ \t]*[A-Za-z0-9+/=]{8,}[ \t]*$")
_PEM_BODY_LINE_RE = re.compile(r"^[ \t]*(?:[A-Za-z0-9+/=]{8,}|[A-Za-z0-9-]+:[ \t][^\r\n]*)[ \t]*$")
_PGP_CRC24_LINE_RE = re.compile(r"^[ \t]*=[A-Za-z0-9+/]{4}[ \t]*$")
_PEM_PADDED_TAIL_RE = re.compile(r"^[ \t]*[A-Za-z0-9+/]{1,7}={1,2}[ \t]*$")
_PEM_SHORT_B64_LINE_RE = re.compile(r"^[ \t]*[A-Za-z0-9+/]{1,7}[ \t]*$")

_SECRET_RE = re.compile(
    r"(?:gh[pousr]_[A-Za-z0-9_]{10,}|github_pat_[A-Za-z0-9_]{10,}|sk-[A-Za-z0-9_-]{10,}"
    r"|xox[abps]-[A-Za-z0-9-]{10,}|AKIA[0-9A-Z]{16}|AIza[0-9A-Za-z_-]{20,}"
    r"|-----BEGIN [A-Z0-9 ]{0,40}(?:PRIVATE KEY|PGP PRIVATE KEY BLOCK)-----"
    r"|-----END [A-Z0-9 ]{0,40}(?:PRIVATE KEY|PGP PRIVATE KEY BLOCK)-----"
    r"|(?:(?<=http://)|(?<=https://))(?:[^/\s:@]{1,128}:[^/\s@]{1,128}@)"
    r"|(?<=/)(?:a/)?[0-9a-f]{48}(?=/|$|[\s?#\"'\),;])"
    r"|(?i:\bBearer\s+[A-Za-z0-9._~+/-]{16,}|Authorization:\s*Basic\s+[A-Za-z0-9._+/=-]{8,})"
    r"|\b(?i:Basic)\s+(?=[A-Za-z0-9+/=]{8,}\b)(?:(?=[A-Za-z0-9+/=]*[0-9+/=])|(?=[A-Za-z0-9+/=]{12,}\b)(?=[A-Za-z0-9+/=]*[A-Z])(?=[A-Za-z0-9+/=]*[a-z]))[A-Za-z0-9+/=]{8,}"
    r"|eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}"
    r"|https://hooks\.slack\.com/services/[A-Za-z0-9/_-]{10,}"
    r"|https://(?:discord\.com|discordapp\.com)/api/webhooks/[A-Za-z0-9/_-]{10,}"
    r"|(?i:\"(?:[a-z0-9_]+_)?(?:api[_-]?key|access[_-]?key|secret[_-]?key|private[_-]?key|signing[_-]?key|encryption[_-]?key|password|passwd|secret|token|access[_-]?token|auth[_-]?token|refresh[_-]?token|session[_-]?token|agent[_-]?token|webhook[_-]?url|credential)\"\s*:\s*\"(?:\\[^\r\n]|[^\"\\\r\n]){1,4096}\")"
    r"|(?i:\b(?:[a-z0-9_]+_)?(?:api[_-]?key|access[_-]?key|secret[_-]?key|private[_-]?key|signing[_-]?key|encryption[_-]?key|password|passwd|secret|token|access[_-]?token|auth[_-]?token|refresh[_-]?token|session[_-]?token|agent[_-]?token|webhook[_-]?url|credential)\s*[:=]\s*(?:\"(?:\\[^\r\n]|[^\"\\\r\n]){1,4096}\"|'(?:\\[^\r\n]|[^'\\\r\n]){1,4096}'|[^\s\"',;]{6,4096}))"
    r"|(?i:[?&](?:token|key|api_key|access_token|secret|password|auth|sig|signature)=[^&\s]+))"
)

DEFAULT_PILOT_DIR = os.path.expanduser("~/.dotomation-pilot")
DEFAULT_OPS_BASE = os.environ.get("DOTS_OPS_BASE") or os.path.expanduser("~/.dots-ops")
MAX_JSON_BYTES = 1024 * 1024
MAX_CMD_TIMEOUT = 25
MIN_HEAL_COOLDOWN_MIN = 10
# Web GPT Agent 2.3.0: a terminal keeps its slot until its output is read, even after it exits, and
# the daemon refuses every new command at 64 retained slots. Archive well before that.
WGPT_ARCHIVE_EXITED_AT = 32
WGPT_STANDING_MARKER = "The user's own standing instructions for this connector:"
DEFAULT_WAIT_SECONDS = 180
RESERVED_OPS_DIRS = ("live", "memory", "listen", "watch", "loops")
# A daemon is idle only when no terminal command runs, no work is active or starting, no session has a turn
# open, and no session made a tool call within this many minutes (an "Unattributed activity" session has no
# turn record, only tool calls).
WGPT_IDLE_QUIET_MIN = 5
# A daemon build whose own CLI has no `wgpt terminal` (it answers INVALID_INPUT "unknown command: terminal") still
# runs every exec_command as a process under the daemon; there, no such process besides these helpers is how
# idle is proven.
WGPT_TERMINAL_UNSUPPORTED = "this daemon build has no `wgpt terminal` command"
WGPT_DAEMON_HELPERS = ("tunnel-client", "cloudflared")
# works.status values that hold no running work (blocked waits on a person; dots_monitor reports it).
WGPT_SETTLED_WORK_STATUSES = ("completed", "cancelled", "blocked", "failed", "paused")
WGPT_RESTART_WAIT_SEC = 45
# Standing instructions waiting on a busy daemon are worth a person's attention only after this long.
WGPT_BUSY_NOTIFY_MIN = 60
WGPT_LOG_MAX_READ = 1024 * 1024
_WGPT_LOG_LINE_RE = re.compile(r"^(\d{4}-\d\d-\d\dT[0-9:.]+Z)\s+\w+\s+(.*)$")
_WGPT_LOG_STOP_RE = re.compile(r"^daemon [0-9A-Za-z-]+ stopping\b")
_WGPT_LOG_TUNNEL_LOST_RE = re.compile(r"^daemon tunnel: (?:WARN poll failed|the connection timed out)")
_WGPT_LOG_UNATTRIBUTED_RE = re.compile(r"^request attribution: .* under Unattributed activity")

PRESETS = {
    "generic": [
        {
            "track": "work",
            "role": "worker",
            "objective": "Execute assigned in-scope tasks sequentially, verify locally, commit on rev/* branches, and continue cleanly.",
            "feeds_to": [],
            "continuous": True,
            "gates": [],
            "allowed_paths": ["*"],
        }
    ],
    "research-3track": [
        {
            "track": "research",
            "role": "researcher",
            "objective": "Analyze lectures, sources, and items sequentially; verify findings and extract atomic insight units without stalling.",
            "feeds_to": ["ontology"],
            "continuous": True,
            "gates": [],
            "allowed_paths": ["research/", "notes/", "data/"],
        },
        {
            "track": "ontology",
            "role": "ontologist",
            "objective": "Formalize verified insight units into explicit ontology schemas, relationships, and structural rules.",
            "feeds_to": ["authoring"],
            "continuous": True,
            "gates": [],
            "allowed_paths": ["ontology/", "specs/", "schemas/"],
        },
        {
            "track": "authoring",
            "role": "implementer",
            "objective": "Implement generation and verification algorithms from ontology rules and verify locally with tests on rev/* branches.",
            "feeds_to": [],
            "continuous": True,
            "gates": ["UNIT_TESTS"],
            "allowed_paths": ["src/", "tests/", "scripts/"],
        },
    ],
    "ux-ui-impl-3track": [
        {
            "track": "ux-research",
            "role": "ux-researcher",
            "objective": "Define target personas, ergonomic workflows, and user friction hypotheses grounded in evidence.",
            "feeds_to": ["ui-research"],
            "continuous": True,
            "gates": [],
            "allowed_paths": ["research/", "ux/", "personas/"],
        },
        {
            "track": "ui-research",
            "role": "ui-designer",
            "objective": "Translate verified UX journeys into layout hierarchy, visual clarity, and concrete UI specifications.",
            "feeds_to": ["skill-impl"],
            "continuous": True,
            "gates": [],
            "allowed_paths": ["ui/", "specs/", "design/"],
        },
        {
            "track": "skill-impl",
            "role": "implementer",
            "objective": "Codify verified UX/UI specs into skills and UI artifacts and verify with lints and checks on rev/* branches.",
            "feeds_to": [],
            "continuous": True,
            "gates": ["LINT_AND_TESTS"],
            "allowed_paths": ["skills/", "src/", "ui/", "tests/"],
        },
    ],
}

_MOD_CACHE = {}


def _now_utc():
    return datetime.datetime.now(datetime.timezone.utc)


def _now_iso():
    return _now_utc().strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_iso(ts):
    if not isinstance(ts, str) or not ts:
        return None
    try:
        dt = datetime.datetime.fromisoformat(ts.replace("Z", "+00:00").replace("z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        return None
    return dt.astimezone(datetime.timezone.utc)


def _age_min(ts, current=None):
    dt = _parse_iso(ts)
    if dt is None:
        return None
    ref = current if current is not None else _now_utc()
    return (ref - dt).total_seconds() / 60.0


def _clean_term(value):
    return _TERM_CTRL_RE.sub("", str(value))


def _clean_oneline(value):
    return re.sub(r"[\r\n\t]+", " ", _clean_term(value)).strip()


def _redact_pem_keys(value):
    if "PRIVATE KEY-----" not in value and "PGP PRIVATE KEY BLOCK-----" not in value:
        return value
    lines = value.splitlines(keepends=True)
    out = []
    i = 0
    n = len(lines)
    while i < n:
        line = lines[i]
        stripped = line.rstrip("\r\n")
        if _PEM_BEGIN_RE.search(stripped):
            end_idx = None
            char_budget = 65536
            j = i + 1
            while j < n and char_budget > 0:
                stripped_j = lines[j].rstrip("\r\n")
                char_budget -= len(lines[j])
                if _PEM_END_RE.search(stripped_j):
                    end_idx = j
                    break
                if _PEM_BEGIN_RE.search(stripped_j):
                    break
                j += 1
            if end_idx is not None:
                eol = "\n" if lines[end_idx].endswith("\n") else ""
                out.append("[REDACTED]" + eol)
                i = end_idx + 1
                continue
            eol = "\n" if line.endswith("\n") else ""
            j = i + 1
            saw_header = False
            while j < n:
                sj = lines[j].rstrip("\r\n")
                if _PEM_HEADER_LINE_RE.match(sj):
                    saw_header = True
                    eol = "\n" if lines[j].endswith("\n") else eol
                    j += 1
                    continue
                if sj.strip() == "" and saw_header and j + 1 < n and _PEM_B64_LINE_RE.match(lines[j + 1].rstrip("\r\n")):
                    saw_header = False
                    eol = "\n" if lines[j].endswith("\n") else eol
                    j += 1
                    continue
                if _PEM_B64_LINE_RE.match(sj):
                    saw_header = False
                    eol = "\n" if lines[j].endswith("\n") else eol
                    j += 1
                    continue
                break
            out.append("[REDACTED]" + eol)
            i = j
            continue
        if _PEM_END_RE.search(stripped):
            if out and _PGP_CRC24_LINE_RE.match(out[-1].rstrip("\r\n")):
                out.pop()
            if out and _PEM_PADDED_TAIL_RE.match(out[-1].rstrip("\r\n")):
                out.pop()
            elif (
                len(out) >= 2
                and _PEM_SHORT_B64_LINE_RE.match(out[-1].rstrip("\r\n"))
                and (_PEM_BODY_LINE_RE.match(out[-2].rstrip("\r\n")) or out[-2].rstrip("\r\n") == "[REDACTED]")
            ):
                out.pop()
            while out and _PEM_BODY_LINE_RE.match(out[-1].rstrip("\r\n")):
                out.pop()
            eol = "\n" if line.endswith("\n") else ""
            out.append("[REDACTED]" + eol)
            i += 1
            continue
        out.append(line)
        i += 1
    return "".join(out)


def _redact_text(value):
    return _SECRET_RE.sub("[REDACTED]", _redact_pem_keys(_clean_term(value)))


def _redact_tree(value):
    if isinstance(value, str):
        return _redact_text(value)
    if isinstance(value, list):
        return [_redact_tree(v) for v in value]
    if isinstance(value, dict):
        return {(_redact_text(k) if isinstance(k, str) else k): _redact_tree(v) for k, v in value.items()}
    return value


def _safe_int(value, default=0, minimum=None):
    if isinstance(value, bool) or value is None:
        return default
    if isinstance(value, int):
        out = value
    elif isinstance(value, str) and re.fullmatch(r"\s*[+-]?\d+\s*", value):
        out = int(value)
    else:
        return default
    if minimum is not None and out < minimum:
        return default
    return out


def _die(msg, code=2):
    print("dots_pilot: " + _clean_oneline(_redact_text(msg)), file=sys.stderr, flush=True)
    raise SystemExit(code)


def _validate_token(label, value):
    if not isinstance(value, str) or not TOKEN_RE.fullmatch(value):
        _die(f"{label} must match {TOKEN_RE.pattern} (got {value!r})")
    return value


def _check_no_symlink_under(base, path):
    base_abs = os.path.abspath(base)
    target_abs = os.path.abspath(path)
    try:
        rel = os.path.relpath(target_abs, base_abs)
    except ValueError:
        return
    if rel in (".", "..") or rel.startswith(".." + os.sep):
        return
    cur = base_abs
    for part in rel.split(os.sep):
        if not part or part == ".":
            continue
        cur = os.path.join(cur, part)
        if os.path.islink(cur):
            raise OSError(f"symlink not allowed in private path: {cur}")


def _resolve_safe_pilot_path(path, label="pilot directory"):
    if not isinstance(path, str) or not path.strip() or any(ch in path for ch in ("\n", "\r", "\x00")):
        _die(f"{label} must be a single-line non-empty path")
    expanded = os.path.abspath(os.path.expanduser(path.strip()))
    euid = os.geteuid() if hasattr(os, "geteuid") else None
    parent = os.path.dirname(expanded)
    leaf = os.path.basename(expanded)
    if os.path.islink(expanded):
        _die(f"{label} must not be a symlink: {expanded}")
    if parent:
        cur = os.path.sep if os.path.isabs(parent) else "."
        for part in parent.split(os.path.sep):
            if not part or part == ".":
                continue
            cur = os.path.join(cur, part)
            try:
                lst = os.lstat(cur)
            except FileNotFoundError:
                continue
            except OSError as exc:
                _die(f"cannot inspect {label} parent {cur}: {exc}")
            if stat.S_ISLNK(lst.st_mode):
                # Allow OS system links like macOS /tmp -> private/tmp owned by root
                if not (euid is not None and lst.st_uid == 0 and lst.st_uid != euid):
                    _die(f"untrusted symlink in {label} parent path: {cur}")
                try:
                    st_chk = os.stat(cur)
                except OSError as exc:
                    _die(f"cannot inspect {label} parent {cur}: {exc}")
            else:
                st_chk = lst
            if not stat.S_ISDIR(st_chk.st_mode):
                _die(f"{label} parent is not a directory: {cur}")
            if euid is not None and st_chk.st_uid not in (0, euid):
                _die(f"untrusted owner on {label} parent {cur}")
            if (st_chk.st_mode & 0o002) and not (st_chk.st_mode & stat.S_ISVTX):
                _die(f"refusing unsticky world-writable {label} parent: {cur}")
        resolved = os.path.realpath(expanded)
        if os.path.islink(resolved):
            _die(f"{label} must not be a symlink: {resolved}")
    else:
        resolved = expanded
    if any(ch in resolved for ch in ("\n", "\r", "\x00")):
        _die(f"{label} must not contain newlines or NUL bytes")
    if os.path.islink(resolved):
        _die(f"{label} must not be a symlink: {resolved}")
    return resolved


def _ensure_private_dir(path, label="pilot directory"):
    apath = _resolve_safe_pilot_path(path, label=label)
    os.makedirs(apath, mode=0o700, exist_ok=True)
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    o_dir = getattr(os, "O_DIRECTORY", 0)
    try:
        dfd = os.open(apath, os.O_RDONLY | o_dir | nofollow | os.O_NONBLOCK)
    except OSError as exc:
        _die(f"unsafe pilot directory {apath}: {exc}")
    try:
        st = os.fstat(dfd)
        if not stat.S_ISDIR(st.st_mode):
            _die(f"pilot path is not a directory: {apath}")
        if st.st_uid != os.geteuid():
            _die(f"pilot directory uid mismatch: {apath}")
        os.fchmod(dfd, 0o700)
    finally:
        with contextlib.suppress(OSError):
            os.close(dfd)
    return apath


def _read_private_bytes(path, base, max_bytes=MAX_JSON_BYTES, require_strict_mode=True):
    _check_no_symlink_under(base, path)
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, os.O_RDONLY | nofollow | os.O_NONBLOCK)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise OSError("not a regular file")
        if st.st_nlink > 1:
            raise OSError("hardlinked file rejected")
        if st.st_uid != os.geteuid():
            raise OSError("file uid mismatch")
        if require_strict_mode and (st.st_mode & 0o077) != 0:
            raise OSError("file permissions too permissive (expected 0600)")
        chunks = []
        total = 0
        while total <= max_bytes:
            chunk = os.read(fd, 65536)
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise OSError(f"file exceeds {max_bytes} bytes")
            chunks.append(chunk)
        return b"".join(chunks)
    finally:
        with contextlib.suppress(OSError):
            os.close(fd)


def _load_private_json(path, base, default=None, require_strict_mode=True):
    if not os.path.lexists(path):
        return default
    raw = _read_private_bytes(path, base, require_strict_mode=require_strict_mode)
    return json.loads(raw.decode("utf-8"))


def _load_private_json_safe(path, base, default=None, require_strict_mode=True):
    try:
        return _load_private_json(path, base, default=default, require_strict_mode=require_strict_mode)
    except (OSError, ValueError, UnicodeDecodeError, RecursionError):
        return default


def _write_private_atomic(path, text_data, base):
    _check_no_symlink_under(base, os.path.dirname(path))
    _check_no_symlink_under(base, path)
    parent = os.path.dirname(path)
    os.makedirs(parent, mode=0o700, exist_ok=True)
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    tmp = os.path.join(parent, f".{os.path.basename(path)}.tmp.{os.getpid()}.{secrets.token_hex(4)}")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | nofollow, 0o600)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_uid != os.geteuid():
            raise OSError("unsafe temporary file")
        data = text_data.encode("utf-8")
        view = memoryview(data)
        sent = 0
        while sent < len(data):
            written = os.write(fd, view[sent:])
            if written <= 0:
                raise OSError("short write")
            sent += written
        os.fsync(fd)
    except BaseException:
        with contextlib.suppress(OSError):
            os.close(fd)
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise
    os.close(fd)
    if os.path.islink(path):
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise OSError(f"target is a symlink: {path}")
    os.replace(tmp, path)
    os.chmod(path, 0o600)


def _append_private_jsonl(path, obj, base):
    _check_no_symlink_under(base, os.path.dirname(path))
    _check_no_symlink_under(base, path)
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    line = (json.dumps(obj, ensure_ascii=False) + "\n").encode("utf-8")
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND | nofollow, 0o600)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_nlink > 1 or st.st_uid != os.geteuid():
            raise OSError("unsafe jsonl log file")
        if (st.st_mode & 0o077) != 0:
            os.fchmod(fd, 0o600)
        os.write(fd, line)
    finally:
        with contextlib.suppress(OSError):
            os.close(fd)


@contextlib.contextmanager
def _pilot_lock(pilot_dir):
    lock_path = os.path.join(pilot_dir, "pilot.lock")
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    fd = None
    acquired = False
    err_msg = None
    try:
        _check_no_symlink_under(pilot_dir, lock_path)
        fd = os.open(lock_path, os.O_RDWR | os.O_CREAT | nofollow | os.O_NONBLOCK, 0o600)
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_nlink > 1 or st.st_uid != os.geteuid():
            err_msg = "unsafe lock file"
            os.close(fd)
            fd = None
        else:
            os.fchmod(fd, 0o600)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
            except BlockingIOError:
                acquired = False
    except OSError as exc:
        err_msg = str(exc)
        if fd is not None:
            with contextlib.suppress(OSError):
                os.close(fd)
            fd = None
    if err_msg:
        _die(f"cannot lock pilot directory: {err_msg}")
    try:
        yield acquired
    finally:
        if fd is not None:
            with contextlib.suppress(OSError):
                os.close(fd)


def _fstat_regular_fd(fd, apath, max_bytes=4 * 1024 * 1024):
    st = os.fstat(fd)
    if not stat.S_ISREG(st.st_mode):
        raise OSError(f"expected regular file: {apath}")
    if st.st_nlink > 1:
        raise OSError(f"refusing hardlinked file: {apath}")
    chunks = []
    total = 0
    while True:
        chunk = os.read(fd, 65536)
        if not chunk:
            break
        total += len(chunk)
        if total > max_bytes:
            raise OSError(f"file exceeds {max_bytes} bytes: {apath}")
        chunks.append(chunk)
    return b"".join(chunks)


def _safe_read_regular_bytes(path, max_bytes=4 * 1024 * 1024):
    apath = os.path.abspath(os.path.expanduser(path))
    if os.path.islink(apath):
        raise OSError(f"refusing symlink: {apath}")
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(apath, os.O_RDONLY | nofollow | os.O_NONBLOCK)
    try:
        return _fstat_regular_fd(fd, apath, max_bytes=max_bytes), apath
    finally:
        with contextlib.suppress(OSError):
            os.close(fd)


def _sha256_file(path):
    raw, _ = _safe_read_regular_bytes(path)
    return hashlib.sha256(raw).hexdigest()


def _load_pinned_module(mod_name, file_path, expected_sha256=None):
    if not isinstance(expected_sha256, str) or not HEX64_RE.fullmatch(expected_sha256):
        raise RuntimeError(f"{mod_name} expected_sha256 missing or invalid")
    raw, apath = _safe_read_regular_bytes(file_path)
    actual = hashlib.sha256(raw).hexdigest()
    if actual != expected_sha256:
        raise RuntimeError(f"{mod_name} sha256 mismatch expected={expected_sha256} actual={actual}")
    cached = _MOD_CACHE.get(apath)
    if cached is not None and cached[0] == actual:
        return cached[1]
    mod_full_name = f"_dotomation_pilot_{mod_name}"
    mod = types.ModuleType(mod_full_name)
    mod.__file__ = apath
    sys.modules[mod_full_name] = mod
    exec(compile(raw.decode("utf-8"), apath, "exec"), mod.__dict__)
    _MOD_CACHE[apath] = (actual, mod)
    return mod


def _check_safe_filesystem_path(raw_path, label="path"):
    if not isinstance(raw_path, str) or not raw_path.strip() or any(c in raw_path for c in ("\n", "\r", "\x00")):
        _die(f"{label} must be a single-line non-empty path")
    apath = os.path.abspath(os.path.expanduser(raw_path.strip()))
    if os.path.islink(apath):
        _die(f"{label} must not be a symlink: {apath}")
    return apath


def _ensure_independent_anchor_dir(anchor_dir, ops_base):
    apath = _resolve_safe_pilot_path(anchor_dir, label="recovery anchor dir")
    real_ops = os.path.realpath(os.path.abspath(os.path.expanduser(ops_base)))
    real_anchor = os.path.realpath(apath)
    try:
        if os.path.commonpath([real_ops, real_anchor]) == real_ops:
            _die(f"recovery anchor_dir must stay outside ops_base ({real_ops}) to remain independent")
    except ValueError:
        pass
    return _ensure_private_dir(apath, label="recovery anchor dir")


def _atomic_replace_owned_file(path, text_data, preserve_mode=True, create_backup=False):
    abs_path = _check_safe_filesystem_path(path, "target file")
    parent = os.path.dirname(abs_path)
    base_name = os.path.basename(abs_path)
    if os.path.islink(parent):
        raise OSError(f"parent directory must not be a symlink: {parent}")
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    o_dir = getattr(os, "O_DIRECTORY", 0)
    o_nb = getattr(os, "O_NONBLOCK", 0)
    dir_fd = os.open(parent, os.O_RDONLY | o_dir | nofollow | o_nb)
    backup_path = None
    try:
        st_p = os.fstat(dir_fd)
        if not stat.S_ISDIR(st_p.st_mode):
            raise OSError(f"{parent} is not a directory")
        if hasattr(os, "geteuid") and st_p.st_uid != os.geteuid():
            raise OSError(f"{parent} uid mismatch")
        st_cur = os.lstat(base_name, dir_fd=dir_fd)
        if stat.S_ISLNK(st_cur.st_mode) or not stat.S_ISREG(st_cur.st_mode) or st_cur.st_nlink != 1:
            raise OSError(f"{abs_path} must be a regular unlinked file")
        if hasattr(os, "geteuid") and st_cur.st_uid != os.geteuid():
            raise OSError(f"{abs_path} uid mismatch")
        mode = stat.S_IMODE(st_cur.st_mode) if preserve_mode else 0o600
        if create_backup:
            rfd = os.open(base_name, os.O_RDONLY | nofollow | o_nb, dir_fd=dir_fd)
            try:
                old_bytes = _fstat_regular_fd(rfd, abs_path, max_bytes=MAX_JSON_BYTES)
            finally:
                with contextlib.suppress(OSError):
                    os.close(rfd)
            ts = _now_utc().strftime("%Y%m%dT%H%M%SZ")
            bak_name = f"{base_name}.bak-dotomation-{ts}"
            if os.path.lexists(os.path.join(parent, bak_name)):
                bak_name = f"{bak_name}-{secrets.token_hex(3)}"
            bfd = os.open(bak_name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | nofollow | o_nb, mode, dir_fd=dir_fd)
            opened_b = False
            try:
                with os.fdopen(bfd, "wb") as bfh:
                    opened_b = True
                    os.fchmod(bfh.fileno(), mode)
                    bfh.write(old_bytes)
                    bfh.flush()
                    os.fsync(bfh.fileno())
            except BaseException:
                if not opened_b:
                    with contextlib.suppress(OSError):
                        os.close(bfd)
                raise
            backup_path = os.path.join(parent, bak_name)

        tmp_name = f".{base_name}.tmp.{os.getpid()}.{secrets.token_hex(4)}"
        tfd = os.open(tmp_name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | nofollow | o_nb, mode, dir_fd=dir_fd)
        opened_t = False
        try:
            with os.fdopen(tfd, "w", encoding="utf-8") as tfh:
                opened_t = True
                os.fchmod(tfh.fileno(), mode)
                tfh.write(text_data)
                tfh.flush()
                os.fsync(tfh.fileno())
            st_chk = os.lstat(base_name, dir_fd=dir_fd)
            if stat.S_ISLNK(st_chk.st_mode) or not stat.S_ISREG(st_chk.st_mode) or st_chk.st_nlink != 1:
                raise OSError(f"{abs_path} changed during write")
            if hasattr(os, "geteuid") and st_chk.st_uid != os.geteuid():
                raise OSError(f"{abs_path} uid mismatch")
            os.replace(tmp_name, base_name, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
        except BaseException:
            if not opened_t:
                with contextlib.suppress(OSError):
                    os.close(tfd)
            with contextlib.suppress(OSError):
                os.unlink(tmp_name, dir_fd=dir_fd)
            raise
    finally:
        with contextlib.suppress(OSError):
            os.close(dir_fd)
    return backup_path


def _parse_argv_json(spec, label):
    if spec is None:
        return None
    if isinstance(spec, list):
        arr = spec
    else:
        try:
            arr = json.loads(spec)
        except ValueError as exc:
            _die(f"{label} must be JSON argv list: {exc}")
    if not isinstance(arr, list) or not arr or not all(isinstance(x, str) and x for x in arr):
        _die(f"{label} must be a non-empty JSON list of non-empty strings")
    return arr


def _safe_placeholder(name, val):
    if name in ("dot", "agent", "project", "id", "track"):
        sv = _clean_oneline(val)
        return sv if TOKEN_RE.fullmatch(sv) else "none"
    if name == "lanes":
        s = re.sub(r"[^A-Za-z0-9._:,-]+", ",", _clean_oneline(val))
        s = re.sub(r",+", ",", s).strip(",")
        while s.startswith("-"):
            s = s.lstrip("-,").strip()
        return (s[:200] if s else "-")
    if name in ("why", "task", "age"):
        s = re.sub(r"[^A-Za-z0-9._:/@+,=\s-]+", "_", _clean_oneline(val))
        s = re.sub(r"\s+", " ", s).strip()
        while s.startswith("-"):
            s = s.lstrip("-").strip()
        return (s[:200] if s else "-")
    # For free-form {text}/{reason}: preserve multiline safely for argv execution (no shell), strip term controls/NUL and secrets
    s = _clean_term(str(val).replace("\x00", "")).strip()
    s = _redact_text(s)
    while s.startswith("-"):
        s = s.lstrip("-").strip()
    if len(s) > 4000:
        s = s[:3997] + "..."
    return s or "-"


def _format_cmd_argv(argv, values):
    return [PLACEHOLDER_RE.sub(lambda m: _safe_placeholder(m.group(1), values.get(m.group(1), "")), part) for part in argv]


def _validate_aside_target(url):
    if not isinstance(url, str) or not ASIDE_URL_RE.fullmatch(url):
        raise ValueError("aside target_url must match https://chatgpt.com/dots/<id>")
    return url


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(req.full_url, code, "redirect refused", headers, fp)


def _open_https_no_redirect(req, timeout=10):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirectHandler())
    return opener.open(req, timeout=timeout)


def _validate_webhook_url(url):
    if not isinstance(url, str) or not url.strip():
        return False, "empty webhook URL"
    raw = url.strip()
    if any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in raw):
        return False, "webhook URL contains whitespace or control chars"
    parsed = urllib.parse.urlparse(raw)
    if parsed.scheme != "https" or not parsed.netloc or not parsed.hostname:
        return False, "webhook URL must be valid https://"
    if parsed.username is not None or parsed.password is not None:
        return False, "webhook URL must not contain userinfo"
    try:
        _ = parsed.port
    except ValueError:
        return False, "webhook URL has invalid port"
    return True, raw


def _verify_loopback_host(host, port):
    h_low = (host or "").lower()
    if h_low not in ("127.0.0.1", "localhost", "::1"):
        raise ValueError("cdp_url must target loopback (127.0.0.1, localhost, or ::1)")
    try:
        infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except OSError as exc:
        raise ValueError(f"cannot resolve loopback host {host}: {exc}") from exc
    if not infos:
        raise ValueError(f"no addresses resolved for {host}")
    for _fam, _type, _proto, _canon, sockaddr in infos:
        ip_str = sockaddr[0].split("%", 1)[0]
        if not ipaddress.ip_address(ip_str).is_loopback:
            raise ValueError(f"non-loopback resolution for {host}: {ip_str}")


def _validate_cdp_url(cdp_url):
    if not isinstance(cdp_url, str) or not cdp_url.strip():
        raise ValueError("cdp_url must be a non-empty loopback URL")
    parsed = urllib.parse.urlparse(cdp_url.strip())
    if parsed.scheme not in ("http", "https"):
        raise ValueError("cdp_url scheme must be http or https")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("cdp_url must not contain credentials")
    host = (parsed.hostname or "").lower()
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    _verify_loopback_host(host, port)
    return parsed.scheme, host, port


def _ws_send_frame(sock, text_payload):
    data = text_payload.encode("utf-8")
    mask = secrets.token_bytes(4)
    header = bytearray([0x81])  # FIN + text opcode
    n = len(data)
    if n < 126:
        header.append(0x80 | n)
    elif n < 65536:
        header.append(0x80 | 126)
        header.extend(n.to_bytes(2, "big"))
    else:
        header.append(0x80 | 127)
        header.extend(n.to_bytes(8, "big"))
    header.extend(mask)
    masked = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
    sock.sendall(bytes(header) + masked)


def _ws_recv_exact(sock, buf, n):
    while len(buf) < n:
        chunk = sock.recv(65536)
        if not chunk:
            raise ConnectionError("unexpected WebSocket EOF")
        buf.extend(chunk)
    out = bytes(buf[:n])
    del buf[:n]
    return out


def _ws_recv_frame(sock, buf):
    first2 = _ws_recv_exact(sock, buf, 2)
    b1, b2 = first2[0], first2[1]
    opcode = b1 & 0x0F
    masked = (b2 & 0x80) != 0
    length = b2 & 0x7F
    if length == 126:
        length = int.from_bytes(_ws_recv_exact(sock, buf, 2), "big")
    elif length == 127:
        length = int.from_bytes(_ws_recv_exact(sock, buf, 8), "big")
    if length > MAX_JSON_BYTES:
        raise ValueError("WebSocket frame too large")
    mask = _ws_recv_exact(sock, buf, 4) if masked else b""
    payload = _ws_recv_exact(sock, buf, length)
    if masked:
        payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    return opcode, payload


def _cdp_send_aside(cdp_url, target_url, message, timeout=15):
    _validate_aside_target(target_url)
    scheme, host, port = _validate_cdp_url(cdp_url)
    url_host = f"[{host}]" if ":" in host else host
    list_url = f"{scheme}://{url_host}:{port}/json/list"
    req = urllib.request.Request(list_url, method="GET")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirectHandler())
    with opener.open(req, timeout=timeout) as resp:
        tabs = json.loads(resp.read(MAX_JSON_BYTES).decode("utf-8"))
    if not isinstance(tabs, list):
        raise RuntimeError("unexpected CDP /json/list response")
    ws_url = None
    norm_tgt = target_url.rstrip("/")
    for tab in tabs:
        if not isinstance(tab, dict):
            continue
        tab_u = str(tab.get("url") or "")
        url_matches = (
            tab_u == target_url
            or tab_u.startswith(target_url + "?")
            or tab_u.startswith(target_url + "#")
            or tab_u.startswith(norm_tgt + "/")
        )
        if tab.get("type") == "page" and url_matches:
            cand = tab.get("webSocketDebuggerUrl")
            if isinstance(cand, str) and cand:
                ws_url = cand
                break
    if not ws_url:
        raise RuntimeError(f"no open browser tab matching {target_url}")
    wsp = urllib.parse.urlparse(ws_url)
    ws_host = (wsp.hostname or "").lower()
    if wsp.scheme != "ws" or wsp.username is not None or wsp.password is not None:
        raise RuntimeError("refused invalid CDP webSocketDebuggerUrl")
    ws_port = wsp.port or port
    _verify_loopback_host(ws_host, ws_port)
    ws_path = (wsp.path or "/") + (f"?{wsp.query}" if wsp.query else "")
    if any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in ws_path):
        raise RuntimeError("refused invalid characters in CDP webSocketDebuggerUrl path")

    js_expr = (
        "(async function(text){"
        "const el = document.querySelector('#prompt-textarea, textarea[data-id], form textarea, [contenteditable=\"true\"]');"
        "if(!el) return {ok:false, reason:'no_prompt_input'};"
        "el.focus();"
        "if('value' in el && el.tagName === 'TEXTAREA'){"
        "const setter = Object.getOwnPropertyDescriptor(window.HTMLTextAreaElement.prototype, 'value').set;"
        "setter.call(el, text);"
        "el.dispatchEvent(new Event('input', {bubbles:true}));"
        "} else {"
        "el.textContent = text;"
        "el.dispatchEvent(new InputEvent('input', {bubbles:true, data:text}));"
        "}"
        "await new Promise(r => setTimeout(r, 80));"
        "const btn = document.querySelector('button[data-testid=\"send-button\"], button[aria-label*=\"Send\"], form button[type=\"submit\"]');"
        "if(btn && !btn.disabled){ btn.click(); return {ok:true, method:'button'}; }"
        "el.dispatchEvent(new KeyboardEvent('keydown', {key:'Enter', code:'Enter', keyCode:13, which:13, bubbles:true}));"
        "return {ok:true, method:'enter'};"
        "})(" + json.dumps(message, ensure_ascii=False) + ")"
    )
    rpc_req = json.dumps({
        "id": 1,
        "method": "Runtime.evaluate",
        "params": {"expression": js_expr, "awaitPromise": True, "returnByValue": True},
    })

    key = base64.b64encode(secrets.token_bytes(16)).decode("ascii")
    expected_accept = base64.b64encode(
        hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode("ascii")).digest()
    ).decode("ascii")
    ws_hdr_host = f"[{ws_host}]" if ":" in ws_host else ws_host
    handshake = (
        f"GET {ws_path} HTTP/1.1\r\n"
        f"Host: {ws_hdr_host}:{ws_port}\r\n"
        f"Upgrade: websocket\r\n"
        f"Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\n"
        f"Sec-WebSocket-Version: 13\r\n\r\n"
    ).encode("ascii")

    with socket.create_connection((ws_host, ws_port), timeout=timeout) as sock:
        sock.settimeout(timeout)
        sock.sendall(handshake)
        buf = bytearray()
        while b"\r\n\r\n" not in buf:
            chunk = sock.recv(4096)
            if not chunk:
                raise ConnectionError("CDP WebSocket handshake closed")
            buf.extend(chunk)
            if len(buf) > 16384:
                raise ConnectionError("CDP handshake too large")
        head_end = buf.index(b"\r\n\r\n")
        head_raw = bytes(buf[:head_end]).decode("latin-1")
        del buf[:head_end + 4]
        status_line = head_raw.split("\r\n", 1)[0]
        if " 101 " not in status_line:
            raise ConnectionError(f"CDP WebSocket rejected: {status_line}")
        accept_hdrs = [
            ln.split(":", 1)[1].strip()
            for ln in head_raw.split("\r\n")[1:]
            if ":" in ln and ln.split(":", 1)[0].strip().lower() == "sec-websocket-accept"
        ]
        if expected_accept not in accept_hdrs:
            raise ConnectionError("CDP Sec-WebSocket-Accept mismatch")

        _ws_send_frame(sock, rpc_req)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            opcode, payload = _ws_recv_frame(sock, buf)
            if opcode == 0x8:
                raise ConnectionError("CDP closed connection before reply")
            if opcode == 0x9:
                if len(payload) > 125:
                    raise ConnectionError("CDP ping frame too large")
                # Ping -> Pong
                pong_mask = secrets.token_bytes(4)
                hdr = bytearray([0x8A, 0x80 | len(payload)]) + pong_mask
                sock.sendall(bytes(hdr) + bytes(b ^ pong_mask[i % 4] for i, b in enumerate(payload)))
                continue
            if opcode != 0x1:
                continue
            resp_obj = json.loads(payload.decode("utf-8"))
            if isinstance(resp_obj, dict) and resp_obj.get("id") == 1:
                val = ((resp_obj.get("result") or {}).get("result") or {}).get("value")
                if isinstance(val, dict) and val.get("ok"):
                    return val
                raise RuntimeError(f"CDP eval failed: {resp_obj}")
    raise TimeoutError("CDP Runtime.evaluate timed out")


def _send_chat_message(cfg, message, values=None):
    chat = cfg.get("chat") if isinstance(cfg.get("chat"), dict) else {}
    transport = chat.get("transport") or "stdout"
    safe_msg = _redact_text(_clean_term(message)).strip()
    if not safe_msg:
        return True, "empty"
    if transport == "stdout":
        print(f"PILOT_CHAT {safe_msg}", flush=True)
        return True, "stdout"
    if transport == "command":
        argv = _parse_argv_json(chat.get("command"), "chat.command")
        if not argv:
            return False, "chat.command not configured"
        vals = dict(values or {})
        vals.setdefault("dot", cfg.get("dot") or "none")
        vals.setdefault("project", cfg.get("project") or "none")
        vals["text"] = safe_msg
        final_argv = _format_cmd_argv(argv, vals)
        try:
            proc = subprocess.run(final_argv, stdin=subprocess.DEVNULL, timeout=MAX_CMD_TIMEOUT)
            return proc.returncode == 0, f"exit={proc.returncode}"
        except subprocess.TimeoutExpired:
            return False, "timeout"
        except OSError as exc:
            return False, f"os_error:{exc.errno}"
    if transport == "aside":
        target_url = chat.get("target_url")
        cdp_url = chat.get("cdp_url") or "http://127.0.0.1:9222"
        try:
            res = _cdp_send_aside(cdp_url, target_url, safe_msg, timeout=15)
            return True, f"aside:{res.get('method', 'ok')}"
        except Exception as exc:
            return False, _clean_oneline(_redact_text(str(exc)))
    return False, f"unknown transport {transport}"


def _send_notification(cfg, title, body_text):
    notify = cfg.get("notify") if isinstance(cfg.get("notify"), dict) else {}
    mode = notify.get("mode") or "stdout"
    msg = _redact_text(_clean_oneline(f"[{title}] {body_text}"))
    if mode == "stdout":
        print(f"PILOT_NOTIFY {msg}", flush=True)
        return True, "stdout"
    if mode == "command":
        argv = _parse_argv_json(notify.get("command"), "notify.command")
        if not argv:
            return False, "notify.command not configured"
        final_argv = _format_cmd_argv(argv, {"dot": cfg.get("dot") or "none", "project": cfg.get("project") or "none", "text": msg, "reason": title})
        try:
            proc = subprocess.run(final_argv, stdin=subprocess.DEVNULL, timeout=MAX_CMD_TIMEOUT)
            return proc.returncode == 0, f"exit={proc.returncode}"
        except subprocess.TimeoutExpired:
            return False, "timeout"
        except OSError as exc:
            return False, f"os_error:{exc.errno}"
    if mode == "webhook":
        env_name = notify.get("webhook_url_env") or "DOTS_PILOT_WEBHOOK_URL"
        if not isinstance(env_name, str) or not ENV_NAME_RE.fullmatch(env_name):
            return False, "invalid webhook_url_env"
        raw_url = os.environ.get(env_name, "").strip()
        if not raw_url:
            return False, f"env {env_name} not set"
        ok_u, val_or_err = _validate_webhook_url(raw_url)
        if not ok_u:
            return False, val_or_err
        payload = json.dumps({"text": msg, "content": msg}, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            val_or_err,
            data=payload,
            headers={"Content-Type": "application/json", "User-Agent": f"dotomation-pilot/{VERSION}"},
            method="POST",
        )
        try:
            with _open_https_no_redirect(req, timeout=10) as resp:
                if 200 <= resp.status < 300:
                    return True, f"http:{resp.status}"
                return False, f"http:{resp.status}"
        except urllib.error.HTTPError as exc:
            return False, f"http:{exc.code}"
        except Exception as exc:
            return False, f"webhook_error:{exc.__class__.__name__}"
    return False, f"unknown notify mode {mode}"


def _build_monitor_cfg(cfg):
    ops_base = os.path.expanduser(cfg.get("ops_base") or DEFAULT_OPS_BASE)
    dh = cfg.get("daemon_health") if isinstance(cfg.get("daemon_health"), dict) else {}
    default_limits = {
        "tail_bytes": 262144,
        "roster_max_bytes": 1048576,
        "command_timeout_seconds": 25,
        "gh_timeout_seconds": 25,
    }
    sess_dir = os.path.expanduser(str(dh["sessions_dir"]).rstrip("/")) if dh.get("sessions_dir") else None
    # the data dir whose work.sqlite the monitor reads for stuck daemon works (dots.<DOT>.stuck)
    data_dir = os.path.abspath(os.path.expanduser(str(dh["data_dir"]))) if dh.get("data_dir") else None
    mpath = cfg.get("monitor_config")
    if mpath:
        raw_mon, _ = _safe_read_regular_bytes(mpath, max_bytes=MAX_JSON_BYTES)
        loaded = json.loads(raw_mon.decode("utf-8"))
        if isinstance(loaded, dict):
            limits = dict(default_limits)
            if isinstance(loaded.get("limits"), dict):
                limits.update(loaded["limits"])
            loaded["limits"] = limits
            loaded.setdefault("thresholds", {"stall_minutes": 30, "active_window_minutes": 15, "long_window_minutes": 60})
            loaded.setdefault("github", {"enabled": False, "repos": []})
            loaded.setdefault("activity", [])
            loaded.setdefault("dots", {cfg["dot"]: {"account": 1, "name": cfg["dot"]}})
            loaded.setdefault("daemon_health", {})
            if isinstance(loaded["daemon_health"], dict):
                loaded["daemon_health"].setdefault("enabled", bool(dh.get("enabled", True)))
                loaded["daemon_health"].setdefault("tail_bytes", 131072)
                loaded["daemon_health"].setdefault("max_session_files", 20)
                loaded["daemon_health"].setdefault("window_minutes", 30)
                if sess_dir and not loaded["daemon_health"].get("sessions_dir"):
                    loaded["daemon_health"]["sessions_dir"] = sess_dir
                if data_dir and not loaded["daemon_health"].get("data_dir"):
                    loaded["daemon_health"]["data_dir"] = data_dir
            return loaded
    act_entries = []
    for i, p in enumerate(dh.get("activity_paths") or []):
        if isinstance(p, str) and p.strip():
            entry = {
                "dot": cfg["dot"],
                "host": "local",
                "label": f"local-{i + 1}",
                "path": os.path.expanduser(p.strip()),
            }
            if sess_dir:
                entry["sessions_dir"] = sess_dir
            act_entries.append(entry)
    dh_cfg = {
        "enabled": bool(dh.get("enabled", True)),
        "window_minutes": 30,
        "max_session_files": 20,
        "tail_bytes": 131072,
    }
    if sess_dir:
        dh_cfg["sessions_dir"] = sess_dir
    if data_dir:
        dh_cfg["data_dir"] = data_dir
    return {
        "ledger": {
            "host": "local",
            "root": os.path.join(ops_base, "live"),
            "dots": [cfg["dot"]],
        },
        "dots": {cfg["dot"]: {"account": 1, "name": cfg["dot"]}},
        "activity": act_entries,
        "github": {"enabled": False, "repos": []},
        "thresholds": {"stall_minutes": 30, "active_window_minutes": 15, "long_window_minutes": 60},
        "limits": default_limits,
        "daemon_health": dh_cfg,
    }


def _decode_monitor_state(doc):
    st = {"agents": {}, "activity": {}, "errors": set(), "daemon_health": {}, "stuck": {}}
    if not isinstance(doc, dict):
        return st
    for raw_k, val in (doc.get("agents") or {}).items():
        if isinstance(raw_k, str) and "\t" in raw_k and isinstance(val, dict):
            st["agents"][tuple(raw_k.split("\t", 1))] = val
    for k, val in (doc.get("activity") or {}).items():
        if isinstance(k, str) and isinstance(val, bool):
            st["activity"][k] = val
    for item in doc.get("errors") or []:
        if isinstance(item, list) and len(item) == 2 and all(isinstance(x, str) for x in item):
            st["errors"].add((item[0], item[1]))
    for raw_k, val in (doc.get("daemon_health") or {}).items():
        if isinstance(raw_k, str) and "\t" in raw_k and isinstance(val, dict):
            st["daemon_health"][tuple(raw_k.split("\t", 1))] = val
    for raw_k, val in (doc.get("stuck") or {}).items():
        if isinstance(raw_k, str) and isinstance(val, dict):
            st["stuck"][raw_k] = val
    return st


def _encode_monitor_state(st):
    return {
        "agents": {f"{k[0]}\t{k[1]}": v for k, v in (st.get("agents") or {}).items() if isinstance(k, tuple) and len(k) == 2},
        "activity": {str(k): bool(v) for k, v in (st.get("activity") or {}).items()},
        "errors": sorted([list(x) for x in (st.get("errors") or set()) if isinstance(x, tuple) and len(x) == 2]),
        "daemon_health": {f"{k[0]}\t{k[1]}": v for k, v in (st.get("daemon_health") or {}).items() if isinstance(k, tuple) and len(k) == 2},
        "stuck": {str(k): v for k, v in (st.get("stuck") or {}).items() if isinstance(v, dict)},
    }


def _cooldown_active(ledger_bucket, key, cooldown_min, current=None):
    ts = ledger_bucket.get(key)
    age = _age_min(ts, current=current)
    if age is None or age < 0:
        return False
    return age < cooldown_min


def _notify_once(cfg, ledger, key, title, body_text, cooldown_min, current=None):
    """Send one notification unless the same key was sent within cooldown_min; True when sent."""
    bucket = ledger.setdefault("notify_cooldowns", {})
    if _cooldown_active(bucket, key, cooldown_min, current=current):
        print(f"PILOT_NOTIFY_COOLDOWN {_clean_oneline(key)}", flush=True)
        return False
    ok_n, detail = _send_notification(cfg, title, body_text)
    if ok_n:
        bucket[key] = _now_iso()
    else:
        print(f"PILOT_NOTIFY_ERROR {_clean_oneline(key)} {_clean_oneline(detail)}", flush=True)
    return ok_n


def _repin_action(cfg, pilot_dir, path):
    """The one action that clears a pin mismatch: the owner checks the changed file, then re-pins with the
    config this pilot already has (init --force without --config would reset chat, notify and heal)."""
    cmd = ["python3", os.path.abspath(__file__), "--pilot-dir", pilot_dir, "init", "--force",
           "--config", os.path.join(pilot_dir, "config.json"), "--no-apply-tracks"]
    for flag, key in (("--dots-py", "dots_py"), ("--dots-monitor-py", "dots_monitor_py")):
        if isinstance(cfg.get(key), str) and cfg[key]:
            cmd += [flag, cfg[key]]
    return f"check that {path} is a release you trust, then re-pin: {shlex.join(cmd)}"


def _verify_dots_pin(cfg):
    raw_dots = cfg.get("dots_py")
    if raw_dots is not None and not isinstance(raw_dots, str):
        return False, None, None, "dots_py must be a string"
    dots_py = os.path.abspath(os.path.expanduser(raw_dots or os.path.join(_TOOL_DIR, "dots.py")))
    expected = cfg.get("dots_sha256")
    try:
        actual = _sha256_file(dots_py)
    except OSError as exc:
        return False, dots_py, None, str(exc)
    if not isinstance(expected, str) or not HEX64_RE.fullmatch(expected):
        return False, dots_py, actual, "dots_sha256 missing or invalid; re-run init --force"
    if actual != expected:
        return False, dots_py, actual, f"sha256 mismatch expected={expected} actual={actual}"
    return True, dots_py, actual, None


def _verify_monitor_pin(cfg):
    mon_py = cfg.get("dots_monitor_py")
    if not mon_py:
        return False, None, None, "dots_monitor_py not configured"
    if not isinstance(mon_py, str):
        return False, None, None, "dots_monitor_py must be a string"
    mon_abs = os.path.abspath(os.path.expanduser(mon_py))
    expected = cfg.get("monitor_sha256")
    try:
        actual = _sha256_file(mon_abs)
    except OSError as exc:
        return False, mon_abs, None, str(exc)
    if not isinstance(expected, str) or not HEX64_RE.fullmatch(expected):
        return False, mon_abs, actual, "monitor_sha256 missing or invalid; re-run init --force"
    if actual != expected:
        return False, mon_abs, actual, f"sha256 mismatch expected={expected} actual={actual}"
    return True, mon_abs, actual, None


def _run_dots(dots_py, ops_base, args, check=False, env_extra=None, expected_sha256=None, timeout=120, lock_fd=None):
    """Run dots.py with the ops folder. `lock_fd`, an open and locked <ops_base>/dots.json.lock, is handed down as
    $DOTS_RULES_LOCK_FD: a current dots.py uses that lock instead of waiting for it."""
    env = dict(os.environ)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    # A pinned dots.py from before 1.7.1 asks for a newer release after its commands unless this says no.
    env["DOTS_AUTO_UPDATE"] = "0"
    env["DOTS_OPS_BASE"] = ops_base
    if env_extra:
        env.update(env_extra)
    extra_fds = ()
    if lock_fd is not None:
        env["DOTS_RULES_LOCK_FD"] = str(lock_fd)
        extra_fds = (lock_fd,)
    if expected_sha256 is not None:
        if not isinstance(expected_sha256, str) or not HEX64_RE.fullmatch(expected_sha256):
            msg = "dots.py expected_sha256 missing or invalid"
            if check:
                raise RuntimeError(msg)
            return subprocess.CompletedProcess([dots_py] + list(args), 2, "", f"dots_pilot: {msg}\n")
        apath = os.path.abspath(os.path.expanduser(dots_py))
        if os.path.islink(apath):
            msg = f"refusing symlink: {apath}"
            if check:
                raise RuntimeError(msg)
            return subprocess.CompletedProcess([apath] + list(args), 2, "", f"dots_pilot: {msg}\n")
        nofollow = getattr(os, "O_NOFOLLOW", 0)
        fd = None
        try:
            fd = os.open(apath, os.O_RDONLY | nofollow | os.O_NONBLOCK)
            raw = _fstat_regular_fd(fd, apath)
            actual = hashlib.sha256(raw).hexdigest()
            if actual != expected_sha256:
                raise RuntimeError(f"dots.py sha256 mismatch expected={expected_sha256} actual={actual}")
            os.lseek(fd, 0, os.SEEK_SET)
        except (OSError, RuntimeError) as exc:
            if fd is not None:
                with contextlib.suppress(OSError):
                    os.close(fd)
            if check:
                raise RuntimeError(str(exc)) from exc
            return subprocess.CompletedProcess([apath] + list(args), 2, "", f"dots_pilot: {exc}\n")
        runner = (
            "import hashlib, os, sys\n"
            "fd = int(sys.argv[1])\n"
            "apath = sys.argv[2]\n"
            "exp = sys.argv[3]\n"
            "chunks = []\n"
            "while True:\n"
            "    c = os.read(fd, 65536)\n"
            "    if not c:\n"
            "        break\n"
            "    chunks.append(c)\n"
            "os.close(fd)\n"
            "raw = b''.join(chunks)\n"
            "if hashlib.sha256(raw).hexdigest() != exp:\n"
            "    raise RuntimeError('dots.py sha256 mismatch on fd')\n"
            "sys.argv = [apath] + sys.argv[4:]\n"
            "ns = {'__name__': '__main__', '__file__': apath}\n"
            "exec(compile(raw.decode('utf-8'), apath, 'exec'), ns)\n"
        )
        cmd = [sys.executable, "-I", "-B", "-c", runner, str(fd), apath, expected_sha256] + list(args)
        try:
            proc = subprocess.run(
                cmd, env=env, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=timeout,
                pass_fds=(fd,) + extra_fds
            )
        finally:
            with contextlib.suppress(OSError):
                os.close(fd)
    else:
        cmd = [sys.executable, dots_py] + list(args)
        proc = subprocess.run(cmd, env=env, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=timeout,
                              pass_fds=extra_fds)
    if check and proc.returncode != 0:
        raise RuntimeError(proc.stderr.strip() or proc.stdout.strip() or f"exit {proc.returncode}")
    return proc


def _resolve_tracks_from_cfg(cfg):
    raw_tracks = cfg.get("tracks")
    if isinstance(raw_tracks, list) and raw_tracks:
        return raw_tracks
    preset_name = cfg.get("preset") or "generic"
    return list(PRESETS.get(preset_name, PRESETS["generic"]))


def _apply_tracks_to_ops(cfg, dots_py, force=False, dots_sha256=None):
    ops_base = os.path.abspath(os.path.expanduser(cfg.get("ops_base") or DEFAULT_OPS_BASE))
    dot = _validate_token("dot", cfg["dot"])
    project = _validate_token("project", cfg["project"])
    if project in RESERVED_OPS_DIRS:
        _die(f"project {project!r} is reserved for dotomation ops dirs")
    sha = dots_sha256 if dots_sha256 is not None else cfg.get("dots_sha256")
    tracks = _resolve_tracks_from_cfg(cfg)
    results = []
    # Ensure ops base exists (Mode 1 dots-only idempotent init when dots.json absent)
    if not os.path.exists(os.path.join(ops_base, "dots.json")):
        _run_dots(dots_py, ops_base, [
            "init", "--mode", "dots-only", "--dot", dot, "--project", f"{project}={project}-main", "--yes"
        ], check=True, expected_sha256=sha)
    for t in tracks:
        if not isinstance(t, dict) or not t.get("track"):
            continue
        tname = _validate_token("track", t.get("track"))
        role = str(t.get("role") or "").strip()
        obj = str(t.get("objective") or f"Execute {tname} track continuously.")
        cmd = [
            "loop", "init", dot, tname,
            "--project", project,
            f"--objective={obj}",
        ]
        if role:
            cmd.append(f"--role={role}")
        if t.get("astra_role"):
            cmd.extend(["--astra-role", str(t["astra_role"])])
        if cfg.get("require_astra_ack") or t.get("require_astra_ack"):
            cmd.append("--require-astra-ack")
        if t.get("continuous", True):
            cmd.append("--continuous")
        for ft in t.get("feeds_to") or []:
            cmd.extend(["--feeds-to", _validate_token("feeds_to", ft)])
        for ap in t.get("allowed_paths") or []:
            cmd.append(f"--allowed-path={ap}")
        for g in t.get("gates") or []:
            cmd.extend(["--gate", _validate_token("gate", g)])
        if force:
            cmd.append("--force")
        proc = _run_dots(dots_py, ops_base, cmd, check=True, expected_sha256=sha)
        results.append({"track": tname, "stdout": proc.stdout.strip()})
    return results


def _format_wake_nudge(dot, project, events, has_loops=True):
    reasons = sorted({c for c in (_clean_oneline(_redact_text(ev.get("why") or ev.get("kind") or "wake")) for ev in events) if c})
    tracks = sorted({c for c in (_clean_oneline(_redact_text(ev.get("track"))) for ev in events if ev.get("track") and ev.get("track") != "none") if c})
    lanes = sorted({c for c in (_clean_oneline(_redact_text(ev.get("lanes"))) for ev in events if ev.get("lanes") and ev.get("lanes") not in ("-", "none")) if c})
    agents = sorted({c for c in (_clean_oneline(_redact_text(ev.get("agent"))) for ev in events if ev.get("agent") and ev.get("agent") != "none") if c})
    dot_s = _clean_oneline(_redact_text(dot)) or "none"
    proj_s = _clean_oneline(_redact_text(project)) or "none"
    parts = [
        f"[PILOT_WAKE dot={dot_s} project={proj_s}]",
        f"reasons={','.join(reasons) or 'wake'}",
    ]
    if tracks:
        parts.append(f"tracks={','.join(tracks)}")
    if lanes:
        parts.append(f"lanes={','.join(lanes)}")
    if agents:
        parts.append(f"agents={','.join(agents)}")
    if has_loops:
        parts.append(
            "Action: execute `dots.py loop claim` / skip single blocked items (`loop block`) / keep reversible local & rev/* progress moving directly without asking owner unless a true hard-stop occurs."
        )
    else:
        parts.append(
            "Action: handle owed mail / unblock or advance active workers cleanly; keep reversible local & rev/* progress moving directly without asking owner unless a true hard-stop occurs."
        )
    return " ".join(parts)


def _perform_daemon_heal(cfg, ledger, pilot_dir):
    dh = cfg.get("daemon_health") if isinstance(cfg.get("daemon_health"), dict) else {}
    if not dh.get("heal"):
        return False, "heal_disabled"
    heal_cooldown = max(MIN_HEAL_COOLDOWN_MIN, _safe_int(dh.get("heal_cooldown_min"), 15, 1))
    last_heal = ledger.get("last_heal_at")
    age = _age_min(last_heal)
    if age is not None and 0 <= age < heal_cooldown:
        return False, f"cooldown_active({int(age)}m<{heal_cooldown}m)"

    custom_cmd = dh.get("heal_cmd")
    if custom_cmd:
        argv = _parse_argv_json(custom_cmd, "daemon_health.heal_cmd")
    else:
        label = dh.get("unit_label")
        if not isinstance(label, str) or not UNIT_LABEL_RE.fullmatch(label):
            return False, "invalid_or_missing_unit_label"
        argv = ["launchctl", "kickstart", "-k", f"gui/{os.geteuid()}/{label}"]

    ledger["last_heal_at"] = _now_iso()
    _write_private_atomic(os.path.join(pilot_dir, "ledger.json"), json.dumps(ledger, indent=1) + "\n", pilot_dir)
    try:
        proc = subprocess.run(argv, stdin=subprocess.DEVNULL, timeout=MAX_CMD_TIMEOUT)
        ok = proc.returncode == 0
        return ok, f"exit={proc.returncode}"
    except subprocess.TimeoutExpired:
        return False, "timeout"
    except OSError as exc:
        return False, f"os_error:{exc.errno}"


def _daemon_health_cfg(cfg):
    dh = cfg.get("daemon_health")
    return dh if isinstance(dh, dict) else {}


def _wgpt_data_dir(cfg):
    """The Web GPT Agent daemon data dir this pilot looks after: daemon_health.data_dir, or the parent of the
    daemon_health.sessions_dir it already scans. None when neither is set; one pilot never picks another
    dot's daemon on its own."""
    dh = _daemon_health_cfg(cfg)
    raw = dh.get("data_dir")
    if not raw and dh.get("sessions_dir"):
        raw = os.path.dirname(os.path.expanduser(str(dh["sessions_dir"]).rstrip("/")))
    return os.path.abspath(os.path.expanduser(str(raw))) if raw else None


def _wgpt_runtime(data_dir):
    """The running daemon's own descriptor (owner-only runtime.json), or None when no live daemon owns data_dir."""
    try:
        raw, _ = _safe_read_regular_bytes(os.path.join(data_dir, "runtime.json"), max_bytes=MAX_JSON_BYTES)
        doc = json.loads(raw.decode("utf-8"))
    except (OSError, ValueError, UnicodeDecodeError):
        return None
    if not isinstance(doc, dict) or not isinstance(doc.get("pid"), int) or not isinstance(doc.get("socket_path"), str) \
            or not isinstance(doc.get("installation_id"), str):
        return None
    try:
        os.kill(doc["pid"], 0)
    except ProcessLookupError:
        return None
    except PermissionError:
        pass
    return doc


def _wgpt_cli_argv(cfg, rt):
    """argv for the daemon's own `wgpt` CLI: daemon_health.wgpt_cli, `wgpt` on PATH, or the cli/ next to the
    running daemon build (read from /proc/<pid>/cmdline on Linux)."""
    configured = _daemon_health_cfg(cfg).get("wgpt_cli")
    if configured:
        return _parse_argv_json(configured, "daemon_health.wgpt_cli")
    on_path = shutil.which("wgpt")
    if on_path:
        return [on_path]
    try:
        with open(f"/proc/{rt['pid']}/cmdline", "rb") as fh:
            argv = [part.decode("utf-8", "replace") for part in fh.read().split(b"\0") if part]
    except OSError:
        return None
    if len(argv) >= 2 and argv[1].endswith(os.path.join("daemon", "index.js")):
        cli = os.path.join(os.path.dirname(os.path.dirname(argv[1])), "cli", "index.js")
        if os.path.isfile(cli):
            return [argv[0], cli]
    return None


def _wgpt_terminal(cfg, data_dir, rt, action):
    """Run `wgpt terminal <status|archive> --json` against the daemon that owns data_dir; returns (doc, error).

    `archive` is the daemon's own operator recovery: it saves the unread output of exited sessions under
    <data_dir>/terminal-archives/ and frees exactly those slots. Running commands keep theirs, and an
    archived session's output can still be read back with write_stdin."""
    cli = _wgpt_cli_argv(cfg, rt)
    if not cli:
        return None, "wgpt CLI not found (set daemon_health.wgpt_cli)"
    with contextlib.ExitStack() as stack:
        target_dir = data_dir
        sock = rt["socket_path"]
        if not os.path.exists(os.path.dirname(sock)):
            # A systemd unit with PrivateTmp=true keeps its socket in the unit's own /tmp. Reach it through the
            # daemon's mount namespace: the CLI reads only runtime.json from --data-dir, so give it a private
            # copy that names the same socket by its /proc/<pid>/root path.
            ns_sock = f"/proc/{rt['pid']}/root{sock}"
            if not os.path.exists(ns_sock):
                return None, "control socket unreachable"
            target_dir = stack.enter_context(tempfile.TemporaryDirectory(prefix="wgpt-ns-"))
            fd = os.open(os.path.join(target_dir, "runtime.json"), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump({**rt, "socket_path": ns_sock}, fh)
        try:
            proc = subprocess.run(
                cli + ["terminal", action, "--data-dir", target_dir, "--json"],
                stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=MAX_CMD_TIMEOUT,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            return None, f"wgpt CLI {exc.__class__.__name__}"
    first = (proc.stdout or "").strip().splitlines()[:1]
    try:
        doc = json.loads(first[0]) if first else None
    except ValueError:
        doc = None
    if not isinstance(doc, dict):
        return None, _clean_oneline(_redact_text(proc.stderr or proc.stdout or f"exit={proc.returncode}"))[:200]
    if isinstance(doc.get("error"), dict):
        if doc["error"].get("code") == "INVALID_INPUT" \
                and str(doc["error"].get("message") or "").startswith("unknown command: terminal"):
            return None, WGPT_TERMINAL_UNSUPPORTED
        return None, _clean_oneline(_redact_text(doc["error"].get("message") or doc["error"].get("code")))[:200]
    return doc, None


def _wgpt_command_processes(pid):
    """(names, error): the processes under the daemon pid that still run. Only a direct child of the daemon named
    as its tunnel helper is left out, with its subtree; a helper name deeper down is a command like any other.
    Output that does not show the daemon's own row is unreadable, never idle."""
    try:
        proc = subprocess.run(["ps", "-A", "-o", "pid=", "-o", "ppid=", "-o", "stat=", "-o", "comm="],
                              stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=MAX_CMD_TIMEOUT)
    except (OSError, subprocess.TimeoutExpired) as exc:
        return None, f"ps {exc.__class__.__name__}"
    if proc.returncode != 0:
        return None, f"ps exit={proc.returncode}"
    children, own_row = {}, False
    for line in proc.stdout.splitlines():
        parts = line.split(None, 3)
        if len(parts) != 4 or not parts[0].isdigit() or not parts[1].isdigit():
            continue
        if int(parts[0]) == pid:
            own_row = True
        if not parts[2].startswith("Z"):
            children.setdefault(int(parts[1]), []).append((int(parts[0]), os.path.basename(parts[3].strip())))
    if not own_row:
        return None, f"ps output has no row for daemon pid {pid}"
    direct = [(child, name) for child, name in children.get(pid, []) if name not in WGPT_DAEMON_HELPERS]
    names = [_clean_oneline(name) for _, name in direct]
    todo = [child for child, _ in direct]
    seen = {pid, *todo}
    while todo:
        for child, name in children.get(todo.pop(), []):
            if child in seen:
                continue
            seen.add(child)
            names.append(_clean_oneline(name))
            todo.append(child)
    return names, None


def _exited_count(status):
    sessions = status.get("sessions") if isinstance(status.get("sessions"), list) else []
    return sum(1 for s in sessions if isinstance(s, dict) and s.get("state") == "exited")


def _wgpt_reclaim_terminals(cfg, retained_hits):
    """Archive exited terminal sessions before they reach the daemon's cap. Returns (ok, detail): ok=None when
    there is nothing to do, True after an archive, False when one was needed and could not run."""
    dh = _daemon_health_cfg(cfg)
    data_dir = _wgpt_data_dir(cfg)
    if dh.get("archive_exited") is False or not data_dir:
        return None, "not_configured"
    rt = _wgpt_runtime(data_dir)
    if rt is None:
        return (False, f"no running daemon owns {data_dir}") if retained_hits else (None, "daemon_not_running")
    status, err = _wgpt_terminal(cfg, data_dir, rt, "status")
    if status is None:
        return (False, f"terminal status unavailable:{err}") if retained_hits else (None, "status_unavailable")
    exited = _exited_count(status)
    summary = f"exited={exited} reserved={status.get('reserved')}/{status.get('limit')}"
    if exited == 0 or (exited < _safe_int(dh.get("archive_exited_at"), WGPT_ARCHIVE_EXITED_AT, 1) and not retained_hits):
        return None, summary
    report, err = _wgpt_terminal(cfg, data_dir, rt, "archive")
    if report is None:
        return False, f"{summary} archive_failed:{err}"
    return True, (f"{summary} archived={report.get('archived')} reclaimed={report.get('reclaimed')} "
                  f"reserved_after={report.get('reserved')}")


_CONTEXT_DOT_RE = re.compile(r"^Context: Dot=([A-Za-z0-9][A-Za-z0-9._:-]*)", re.MULTILINE)


def _wgpt_busy_reason(cfg, data_dir, rt, current=None):
    """Why the daemon that owns data_dir may be working right now, or None once its own records prove it idle:
    no terminal command running (`wgpt terminal status`; on a build without it, no process under the daemon
    besides its tunnel helper), no work in work.sqlite that is active or starting, and no session with an open
    turn or a tool call in the last WGPT_IDLE_QUIET_MIN minutes. A record that cannot be read proves nothing,
    so it counts as busy."""
    status, err = _wgpt_terminal(cfg, data_dir, rt, "status")
    if err == WGPT_TERMINAL_UNSUPPORTED:
        names, perr = _wgpt_command_processes(rt["pid"])
        if names is None:
            return f"daemon processes unreadable ({perr})"
        if names:
            return f"{len(names)} process(es) running under the daemon ({', '.join(sorted(set(names)))[:120]})"
    elif status is None:
        return f"terminal status unavailable ({err})"
    else:
        running = [s for s in status.get("sessions") or [] if isinstance(s, dict) and s.get("state") == "running"]
        if running:
            return f"{len(running)} terminal command(s) running"
    db = os.path.join(data_dir, "work.sqlite")
    if os.path.isfile(db):
        live = os.path.exists(db + "-wal") or os.path.exists(db + "-shm")
        uri = f"file:{urllib.parse.quote(db)}?mode=ro{'' if live else '&immutable=1'}"
        marks = ",".join("?" for _ in WGPT_SETTLED_WORK_STATUSES)
        try:
            con = sqlite3.connect(uri, uri=True, timeout=5)
            try:
                row = con.execute(f"SELECT work_id, status FROM works WHERE status NOT IN ({marks}) LIMIT 1",
                                  WGPT_SETTLED_WORK_STATUSES).fetchone()
            finally:
                con.close()
        except sqlite3.Error as exc:
            return f"work.sqlite unreadable ({exc.__class__.__name__})"
        if row:
            return f"work {_clean_oneline(row[0])} is {_clean_oneline(row[1])}"
    sess_root = os.path.join(data_dir, "sessions")
    try:
        metas = [os.path.join(sess_root, d, "meta.json") for d in os.listdir(sess_root)]
    except FileNotFoundError:
        metas = []
    except OSError as exc:
        return f"sessions unreadable ({exc.__class__.__name__})"
    metas = [m for m in metas if os.path.isfile(m)]
    metas.sort(key=lambda m: os.stat(m).st_mtime, reverse=True)
    now_ms = (current or _now_utc()).timestamp() * 1000
    for meta_path in metas[:20]:
        try:
            meta = json.loads(_safe_read_regular_bytes(meta_path, max_bytes=MAX_JSON_BYTES)[0].decode("utf-8"))
        except (OSError, ValueError, UnicodeDecodeError):
            return f"session record unreadable: {meta_path}"
        if not isinstance(meta, dict):
            continue
        sid = _clean_oneline(meta.get("id") or os.path.basename(os.path.dirname(meta_path)))
        if meta.get("activeTurnId"):
            return f"session {sid} has a turn in progress"
        last_call = meta.get("lastToolCallAt")
        if isinstance(last_call, (int, float)) and not isinstance(last_call, bool) \
                and now_ms - last_call < WGPT_IDLE_QUIET_MIN * 60000:
            return f"session {sid} made a tool call {max(0, int((now_ms - last_call) / 1000))}s ago"
    return None


def _wgpt_wait_served(data_dir, file_text, wait_sec):
    """After a restart: True once the daemon now running at data_dir serves file_text, within wait_sec."""
    deadline = time.monotonic() + wait_sec
    while True:
        rt = _wgpt_runtime(data_dir)
        if rt is not None and _wgpt_standing_state(data_dir, rt)[1] == file_text:
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(1)


def _wgpt_sync_instructions(cfg, ledger, pilot_dir, dot, cooldown_min, current=None):
    """The daemon reads config.json only when it starts, and its own settings save writes what it serves back
    over the file. When config.json holds standing instructions it does not serve yet, restart it once through
    the opt-in heal (with the heal cooldown) as soon as it is idle, then check that it serves them. A person is
    told only when heal is off, the daemon stays busy, or the restart did not take. Before that, when this pilot
    manages the daemon (daemon_health.data_dir set, reapply_instructions not false), config.json is first brought
    back to the text this pilot renders now."""
    data_dir = _wgpt_data_dir(cfg)
    rt = _wgpt_runtime(data_dir) if data_dir else None
    if rt is None:
        return
    dh = _daemon_health_cfg(cfg)
    if dh.get("data_dir") and dh.get("reapply_instructions", True) is not False:
        _wgpt_reapply_instructions(cfg, ledger, pilot_dir, data_dir, dot, cooldown_min, current)
    file_text, served = _wgpt_standing_state(data_dir, rt)
    if served is not None and served == file_text:
        ledger.pop("instructions_pending", None)
        return
    m = _CONTEXT_DOT_RE.search(file_text)
    if served is None or not file_text or (m and m.group(1) != dot):
        return  # nothing to load, or text for another dot: doctor reports both, a restart fixes neither
    sha = hashlib.sha256(file_text.encode("utf-8")).hexdigest()[:16]
    pend = ledger.get("instructions_pending")
    if not isinstance(pend, dict) or pend.get("sha") != sha:
        pend = ledger["instructions_pending"] = {"sha": sha, "since": _now_iso()}
    key = f"instructions:{dot}:{sha}"
    title = f"INSTRUCTIONS_PENDING {dot}"
    if pend.get("restarted_at"):
        print(f"PILOT_INSTRUCTIONS dot={dot} sha={sha} state=not_served_after_restart", flush=True)
        _notify_once(cfg, ledger, key, title, f"the daemon at {data_dir} was restarted but still serves other standing "
                     "instructions than its config.json; restart it by hand", cooldown_min, current)
        return
    if not dh.get("heal"):
        print(f"PILOT_INSTRUCTIONS dot={dot} sha={sha} state=pending heal=off", flush=True)
        _notify_once(cfg, ledger, key, title, f"the daemon at {data_dir} serves its old standing instructions until it "
                     "restarts; restart it when no command is running", cooldown_min, current)
        return
    busy = _wgpt_busy_reason(cfg, data_dir, rt, current)
    if busy:
        print(f"PILOT_INSTRUCTIONS dot={dot} sha={sha} state=pending busy={_clean_oneline(busy)}", flush=True)
        waited = _age_min(pend.get("since"), current=current)
        if waited is not None and waited >= WGPT_BUSY_NOTIFY_MIN:
            _notify_once(cfg, ledger, key, title, f"the daemon at {data_dir} has served its old standing instructions "
                         f"for {int(waited)}m because it stays busy ({busy}); restart it when that ends",
                         cooldown_min, current)
        return
    healed, detail = _perform_daemon_heal(cfg, ledger, pilot_dir)
    if not healed:
        print(f"PILOT_INSTRUCTIONS dot={dot} sha={sha} state=pending heal={_clean_oneline(detail)}", flush=True)
        if not detail.startswith("cooldown_active"):
            _notify_once(cfg, ledger, key, title, f"restarting the daemon at {data_dir} to load its new standing "
                         f"instructions failed ({detail}); restart it by hand", cooldown_min, current)
        return
    pend["restarted_at"] = _now_iso()
    served_now = _wgpt_wait_served(data_dir, file_text, _safe_int(dh.get("restart_wait_sec"), WGPT_RESTART_WAIT_SEC, 0))
    print(f"PILOT_INSTRUCTIONS dot={dot} sha={sha} state=restarted served={str(served_now).lower()}", flush=True)
    if served_now:
        ledger.pop("instructions_pending", None)
    else:
        _notify_once(cfg, ledger, key, title, f"the daemon at {data_dir} was restarted but still serves other standing "
                     "instructions than its config.json; restart it by hand", cooldown_min, current)


def _read_log_range(path, start, end):
    """Complete lines of path between byte offsets start and end (at most WGPT_LOG_MAX_READ of the newest), and
    the offset after the last complete line."""
    skipped = end - start > WGPT_LOG_MAX_READ
    begin = end - WGPT_LOG_MAX_READ if skipped else start
    with open(path, "rb") as fh:
        fh.seek(begin)
        raw = fh.read(end - begin)
    cut = raw.rfind(b"\n") + 1
    lines = raw[:cut].decode("utf-8", "replace").splitlines()
    return (lines[1:] if skipped else lines), begin + cut


def _wgpt_new_log_lines(data_dir, pos):
    """app.log lines the daemon wrote since pos ({ino, pos}), including the rest of a file it rotated to
    app.log.1 meanwhile, and the new position. A first look starts at the end: history is not news."""
    path = os.path.join(data_dir, "app.log")
    try:
        st = os.stat(path)
    except OSError:
        return [], pos
    if not isinstance(pos, dict) or not isinstance(pos.get("ino"), int) or not isinstance(pos.get("pos"), int):
        return [], {"ino": st.st_ino, "pos": st.st_size}
    lines = []
    start = pos["pos"]
    if pos["ino"] != st.st_ino:
        with contextlib.suppress(OSError):
            old = os.stat(path + ".1")
            if old.st_ino == pos["ino"] and old.st_size >= start:
                lines += _read_log_range(path + ".1", start, old.st_size)[0]
        start = 0
    elif st.st_size < start:
        start = 0
    try:
        more, end = _read_log_range(path, start, st.st_size)
    except OSError:
        return lines, pos
    return lines + more, {"ino": st.st_ino, "pos": end}


def _wgpt_daemon_events(cfg, ledger, dot):
    """What the daemon Dots reaches this host through did since the last tick that a person should hear about,
    as (kind, title, one line naming the action): a restart this pilot did not ask for (an unclean one is a
    kill, such as the out-of-memory kill systemd restarts without a word), tunnel loss, and tool calls filed
    under "Unattributed activity"."""
    data_dir = _wgpt_data_dir(cfg)
    if not data_dir:
        return []
    prev = ledger.get("daemon_watch") if isinstance(ledger.get("daemon_watch"), dict) else {}
    lines, log_pos = _wgpt_new_log_lines(data_dir, prev.get("log"))
    watch = dict(prev, log=log_pos)
    parsed = [(m.group(1), m.group(2)) for m in (_WGPT_LOG_LINE_RE.match(ln) for ln in lines) if m]
    out = []
    rt = _wgpt_runtime(data_dir)
    if rt is not None:
        instance = str(rt.get("instance_id") or rt.get("started_at") or rt["pid"])
        if prev.get("instance") and instance != prev["instance"]:
            heal_at, seen_at = _parse_iso(ledger.get("last_heal_at")), _parse_iso(prev.get("seen_at"))
            if heal_at is not None and seen_at is not None and heal_at >= seen_at:
                print(f"PILOT_DAEMON_RESTART dot={dot} by=pilot pid={rt['pid']}", flush=True)
            else:
                clean = any(_WGPT_LOG_STOP_RE.match(msg) for _, msg in parsed)
                how = "after a clean stop" if clean else "without a clean stop (it was killed, for example out of memory)"
                out.append(("restart", f"DAEMON_RESTARTED {dot}",
                            f"the daemon at {data_dir} restarted {how} at {_clean_oneline(rt.get('started_at') or '-')} "
                            f"(pid {prev.get('pid')} -> {rt['pid']}); if it repeats, check its service log for the cause"))
        watch.update(instance=instance, pid=rt["pid"], seen_at=_now_iso())
    lost = [(t, msg) for t, msg in parsed if _WGPT_LOG_TUNNEL_LOST_RE.match(msg)]
    if lost:
        out.append(("tunnel", f"DAEMON_TUNNEL {dot}",
                    f"the daemon at {data_dir} lost its tunnel {len(lost)} time(s), last at {lost[-1][0]} "
                    f"({_clean_oneline(lost[-1][1])[:160]}); if Dots cannot reach this host, pick the tunnel again in ChatGPT"))
    unattributed = [t for t, msg in parsed if _WGPT_LOG_UNATTRIBUTED_RE.match(msg)]
    if unattributed:
        out.append(("unattributed", f"DAEMON_UNATTRIBUTED {dot}",
                    f"the daemon at {data_dir} filed {len(unattributed)} tool call(s) since {unattributed[0]} under "
                    "Unattributed activity (no page evidence); keep the dot's ChatGPT page open in the daemon's browser"))
    ledger["daemon_watch"] = watch
    return out


def _program_problem(argv):
    """None when argv's program exists and this user may run it, else what is wrong with it."""
    if not isinstance(argv, list) or not argv or not isinstance(argv[0], str) or not argv[0]:
        return "no command configured"
    prog = argv[0]
    path = os.path.expanduser(prog) if os.sep in prog else shutil.which(prog)
    if not path or not os.path.exists(path):
        return f"{prog} not found"
    if not os.path.isfile(path) or not os.access(path, os.X_OK):
        return f"{prog} is not executable"
    return None


def _cdp_unreachable(cdp_url, timeout=3):
    """None when a browser answers the loopback DevTools endpoint's /json/version, else why not."""
    scheme, host, port = _validate_cdp_url(cdp_url)
    url_host = f"[{host}]" if ":" in host else host
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirectHandler())
    try:
        with opener.open(urllib.request.Request(f"{scheme}://{url_host}:{port}/json/version", method="GET"),
                         timeout=timeout) as resp:
            doc = json.loads(resp.read(MAX_JSON_BYTES).decode("utf-8"))
    except (OSError, ValueError, UnicodeDecodeError) as exc:
        return _clean_oneline(f"{exc.__class__.__name__}: {exc}")[:160]
    if not isinstance(doc, dict) or not doc.get("Browser"):
        return "the answer is not a DevTools version document"
    return None


def _doctor_host_commands(cfg, add_check):
    """Each external command this config would run: present, or missing with what needs it."""
    dh = _daemon_health_cfg(cfg)
    mon = {}
    if cfg.get("monitor_config"):
        with contextlib.suppress(OSError, ValueError, UnicodeDecodeError):
            mon = json.loads(_safe_read_regular_bytes(cfg["monitor_config"], max_bytes=MAX_JSON_BYTES)[0].decode("utf-8"))
    mon = mon if isinstance(mon, dict) else {}
    hosts = {str(s.get("host") or "local") for s in (mon.get("activity") or []) if isinstance(s, dict)}
    hosts.add(str((mon.get("ledger") or {}).get("host") or "local") if isinstance(mon.get("ledger"), dict) else "local")
    remote = sorted(h for h in hosts if h not in ("local", "localhost", ""))
    heal_launchctl = bool(dh.get("heal")) and not dh.get("heal_cmd")
    wants = {
        "git": (True, "subdots contracts and git hooks read `git status`; install git"),
        "ssh": (bool(remote), f"monitor_config reads remote hosts {remote}; install OpenSSH and set up key login"),
        "gh": (bool((mon.get("github") or {}).get("enabled")) if isinstance(mon.get("github"), dict) else False,
               "monitor_config github.enabled needs the GitHub CLI; install gh and run `gh auth login`"),
        "launchctl": (heal_launchctl and sys.platform == "darwin",
                      "daemon_health.heal without heal_cmd restarts a launchd unit; on Linux set heal_cmd instead"),
    }
    for name, (needed, guidance) in wants.items():
        found = shutil.which(name)
        if found:
            add_check(f"cmd_{name}", True, found)
        elif needed:
            add_check(f"cmd_{name}", False, f"missing: {guidance}")
        else:
            add_check(f"cmd_{name}", True, "not installed; this config does not use it")
    if heal_launchctl and sys.platform != "darwin":
        add_check("daemon_heal_cmd", False, "heal is on without heal_cmd and launchctl exists only on macOS; set daemon_health.heal_cmd")


_DOT_LINK_ACCOUNT_RE = re.compile(r"^https://chatgpt\.com/dots/([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})"
                                  r"(?:~[0-9a-f]{8,64})?\Z")
# One Aside call in dots.py (ASIDE_TIMEOUT 150 s) plus 30 s: how long a dot-rules write may hold the lock.
DOTS_JSON_LOCK_WAIT_S = 180


@contextlib.contextmanager
def _dots_json_lock(ops_base):
    """Hold <ops_base>/dots.json.lock, the lock dots.py takes to check "dot_rules" before a write and to change it in
    `init`: while the pilot holds it, its off decision stays true and no init changes the setting. The first wait
    prints one LOCK_WAIT line on stderr; a wait past DOTS_JSON_LOCK_WAIT_S raises OSError."""
    path = os.path.join(os.path.abspath(ops_base), "dots.json.lock")
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NONBLOCK | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_uid != os.geteuid():
            raise OSError(f"{path} is not a regular file of this user")
        deadline = time.monotonic() + DOTS_JSON_LOCK_WAIT_S
        waited = False
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise OSError(f"{path} is held by a dot-rules run or init") from None
                if not waited:
                    waited = True
                    print(f"LOCK_WAIT {path}: a dot-rules run or init holds it; waiting up to "
                          f"{DOTS_JSON_LOCK_WAIT_S}s", file=sys.stderr, flush=True)
                time.sleep(0.05)
        yield fd
    finally:
        os.close(fd)


def _dot_rules_off_here(ops_base, dot):
    """(off, why) from ops_base/dots.json as the pilot reads it itself: off when the dot's entry, or another entry
    whose chat link names the same account, sets "dot_rules": false. A dots.json that exists but cannot be read
    gives `why` (nothing is written on a setting the pilot cannot see)."""
    path = os.path.join(ops_base, "dots.json")
    try:
        doc = _load_private_json(path, ops_base, default={}, require_strict_mode=False)
    except (OSError, ValueError, UnicodeDecodeError, RecursionError) as exc:
        return True, f"cannot read {path} ({exc.__class__.__name__}), so dot-rules did not run"
    entries = [x for x in (doc.get("dots") if isinstance(doc, dict) else None) or [] if isinstance(x, dict)]

    def account(x):
        m = _DOT_LINK_ACCOUNT_RE.fullmatch(x["url"]) if isinstance(x.get("url"), str) else None
        return m.group(1) if m else None

    acct = next((a for a in (account(x) for x in entries if x.get("id") == dot) if a), None)
    for x in entries:
        if x.get("dot_rules") is False and (x.get("id") == dot or (acct and account(x) == acct)):
            return True, None
    return False, None


def _doctor_dot_rules(cfg, dots_py, ops_base, add_check):
    """The pinned dots.py checks, and fixes, the assignment rule block in this pilot's dot's own custom
    instructions. Checked only when dots.json gives the dot a chat link: like the other checks, doctor looks at
    what the config uses. A dot the owner keeps out is decided here, before the pinned dots.py runs, under the
    dots.json lock the pilot holds until that run ends: an older pinned dots.py that knows neither the setting nor
    the lock never reads or writes a dot set off, and no `init --dot-rules` changes the setting meanwhile."""
    dot = cfg.get("dot")
    if not isinstance(dot, str):
        return
    if not os.path.lexists(os.path.join(ops_base, "dots.json")):
        return  # no dots.json, so no chat link: nothing to check
    with contextlib.ExitStack() as held:
        try:
            lock_fd = held.enter_context(_dots_json_lock(ops_base))
        except OSError as exc:
            add_check("dot_rules", False, f"{dot}: cannot lock dots.json ({exc}); run doctor again")
            return
        off, why = _dot_rules_off_here(ops_base, dot)
        if why:
            add_check("dot_rules", False, f"{dot}: {why}; fix its permissions, then run doctor again")
            return
        if off:
            add_check("dot_rules", True, f"{dot} off (dots.json sets dot_rules false; its own instructions are not "
                      "read or written)")
            return
        try:
            proc = _run_dots(dots_py, ops_base, ["dot-rules", "--dot", dot, "--json"],
                             expected_sha256=cfg.get("dots_sha256"), timeout=900, lock_fd=lock_fd)
        except subprocess.TimeoutExpired:
            add_check("dot_rules", False, f"{dot}: dots.py dot-rules gave no answer in 900s")
            return
    if proc.returncode == 2:  # the dot is not in dots.json
        return
    try:
        res = json.loads(proc.stdout)["dots"][0]
    except (ValueError, KeyError, IndexError, TypeError):
        add_check("dot_rules", False, (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()[:300])
        return
    if res.get("code") == "no_link":
        return
    if res.get("state") in ("unchanged", "added", "updated", "off"):
        add_check("dot_rules", True, f"{dot} {res['state']} pin={res.get('pin')} sha={res.get('sha')}"
                  + (f" backup={res['backup']}" if res.get("backup") else ""))
    else:
        add_check("dot_rules", False, f"{dot}: {res.get('reason')}; {res.get('action')}")


def _doctor_wgpt_daemon(cfg, add_check):
    """The Web GPT Agent daemon Dots reaches this host through: running, terminal slots reachable, and the
    standing instructions it actually serves (non-empty, equal to config.json, naming this pilot's dot).
    daemon_health.data_dir requires that daemon to run; a data dir only derived from sessions_dir is checked
    while a daemon runs there. Skipped when neither is configured."""
    data_dir = _wgpt_data_dir(cfg)
    if not data_dir:
        add_check("wgpt_daemon", True, "not configured (set daemon_health.data_dir to check the daemon Dots uses)")
        return
    rt = _wgpt_runtime(data_dir)
    if rt is None:
        if _daemon_health_cfg(cfg).get("data_dir"):
            add_check("wgpt_daemon", False, f"no running Web GPT Agent daemon owns {data_dir}; Dots cannot reach this host until its service runs")
        else:
            add_check("wgpt_daemon", True, f"no daemon runs at {data_dir} (derived from daemon_health.sessions_dir); "
                                           "set daemon_health.data_dir to require one")
        return
    add_check("wgpt_daemon", True, f"pid={rt['pid']} data_dir={data_dir} version={rt.get('version')}")
    status, err = _wgpt_terminal(cfg, data_dir, rt, "status")
    if err == WGPT_TERMINAL_UNSUPPORTED:
        heal = bool(_daemon_health_cfg(cfg).get("heal"))
        add_check("wgpt_terminal", heal, f"{WGPT_TERMINAL_UNSUPPORTED}: idle is read from the processes under it, and "
                  "only a restart frees its terminal slots" + ("" if heal else "; turn on daemon_health.heal so the "
                  "pilot restarts it, or run a daemon build that has `wgpt terminal`"))
    else:
        add_check("wgpt_terminal", status is not None,
                  f"exited={_exited_count(status)} reserved={status.get('reserved')}/{status.get('limit')}" if status
                  else f"terminal status unavailable ({err}); exited sessions cannot be archived automatically")
    file_text, served = _wgpt_standing_state(data_dir, rt)
    m = _CONTEXT_DOT_RE.search(file_text)
    if not file_text:
        add_check("wgpt_instructions", False, "config.json mcp.instructions is empty; run `wgpt-instructions apply`, then restart the daemon")
    elif m and cfg.get("dot") and m.group(1) != cfg["dot"]:
        add_check("wgpt_instructions", False, f"instructions name Dot={m.group(1)} but this pilot's dot is {cfg['dot']}; re-render with --dot {cfg['dot']}")
    elif served is None:
        add_check("wgpt_instructions", False, "could not read the running daemon's initialize instructions")
    elif served != file_text:
        add_check("wgpt_instructions", False, "the running daemon serves other instructions than config.json; run `check`, then restart the daemon")
    else:
        add_check("wgpt_instructions", True, f"served sha256={hashlib.sha256(served.encode('utf-8')).hexdigest()[:16]}")


def _wgpt_standing_state(data_dir, rt):
    """(file_text, served_text) of the daemon's standing mcp.instructions. served_text is what a fresh MCP
    initialize returns now ('' when the daemon serves none), or None when the probe cannot run."""
    try:
        raw, _ = _safe_read_regular_bytes(os.path.join(data_dir, "config.json"), max_bytes=MAX_JSON_BYTES)
        mcp = (json.loads(raw.decode("utf-8")) or {}).get("mcp") or {}
        file_text = str(mcp.get("instructions") or "").strip()
    except (OSError, ValueError, UnicodeDecodeError, AttributeError):
        file_text = ""
    url = ((rt.get("mcp") or {}) if isinstance(rt.get("mcp"), dict) else {}).get("core")
    parsed = urllib.parse.urlsplit(url) if isinstance(url, str) else None
    if not parsed or parsed.scheme != "http" or parsed.hostname not in ("127.0.0.1", "localhost", "::1"):
        return file_text, None
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
        "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "dots_pilot-doctor", "version": VERSION}}}).encode()
    req = urllib.request.Request(url, data=body, method="POST", headers={
        "Content-Type": "application/json", "Accept": "application/json, text/event-stream"})
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            text = resp.read(1024 * 1024).decode("utf-8", "replace")
        data_lines = [ln[5:].strip() for ln in text.splitlines() if ln.startswith("data:")]
        served = json.loads(data_lines[-1] if data_lines else text)["result"].get("instructions") or ""
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return file_text, None
    return file_text, served.split(WGPT_STANDING_MARKER, 1)[1].strip() if WGPT_STANDING_MARKER in served else ""

def cmd_init(args):
    pilot_dir = _ensure_private_dir(args.pilot_dir)
    base_cfg = {}
    if args.config:
        try:
            raw_cfg, _ = _safe_read_regular_bytes(args.config, max_bytes=MAX_JSON_BYTES)
            loaded = json.loads(raw_cfg.decode("utf-8"))
        except (OSError, ValueError, UnicodeDecodeError) as exc:
            _die(f"cannot load --config: {exc}")
        if not isinstance(loaded, dict):
            _die("--config must contain a JSON object")
        base_cfg = loaded
    dot = _validate_token("dot", args.dot or base_cfg.get("dot") or "DOT-A")
    project = _validate_token("project", args.project or base_cfg.get("project") or "default")
    if project in RESERVED_OPS_DIRS:
        _die(f"project {project!r} is reserved for dotomation ops dirs")
    ops_base = os.path.abspath(os.path.expanduser(args.ops_base or base_cfg.get("ops_base") or DEFAULT_OPS_BASE))
    has_custom_tracks = args.preset is None and args.config and isinstance(base_cfg.get("tracks"), list) and bool(base_cfg["tracks"])
    if args.preset is not None:
        if args.preset not in PRESETS:
            _die(f"unknown preset {args.preset!r}; choose from {list(PRESETS)}")
        preset = args.preset
    elif args.config:
        raw_preset = base_cfg.get("preset")
        if has_custom_tracks:
            preset = str(raw_preset or "custom")
            if preset != "custom" and preset not in PRESETS:
                _die(f"unknown config preset {preset!r}; choose from {list(PRESETS)} or 'custom'")
        else:
            preset = str(raw_preset or "research-3track")
            if preset not in PRESETS:
                _die(f"unknown config preset {preset!r}; choose from {list(PRESETS)}")
    else:
        preset = "research-3track"

    dots_py = os.path.abspath(os.path.expanduser(args.dots_py or os.path.join(_TOOL_DIR, "dots.py")))
    mon_py = os.path.abspath(os.path.expanduser(args.dots_monitor_py or os.path.join(_TOOL_DIR, "dots_monitor.py")))
    try:
        dots_sha = _sha256_file(dots_py)
    except OSError as exc:
        _die(f"dots.py unusable at {dots_py}: {exc}")
    mon_sha = None
    if os.path.lexists(mon_py):
        try:
            mon_sha = _sha256_file(mon_py)
        except OSError as exc:
            _die(f"dots_monitor.py unusable at {mon_py}: {exc}")
    elif args.dots_monitor_py:
        _die(f"dots_monitor.py not found at {mon_py}")

    chat_cfg = dict(base_cfg.get("chat") or {})
    if args.chat_transport:
        chat_cfg["transport"] = args.chat_transport
    chat_cfg.setdefault("transport", "stdout")
    if chat_cfg["transport"] not in ("stdout", "command", "aside"):
        _die("chat.transport must be stdout, command, or aside")
    if args.target_url:
        chat_cfg["target_url"] = args.target_url
    if chat_cfg["transport"] == "aside":
        try:
            _validate_aside_target(chat_cfg.get("target_url"))
            _validate_cdp_url(args.cdp_url or chat_cfg.get("cdp_url") or "http://127.0.0.1:9222")
        except ValueError as exc:
            _die(str(exc))
    if args.cdp_url:
        chat_cfg["cdp_url"] = args.cdp_url
    if args.chat_cmd is not None:
        chat_cfg["command"] = _parse_argv_json(args.chat_cmd, "--chat-cmd")
    chat_cfg.setdefault("board_heartbeat_min", 30)

    notify_cfg = dict(base_cfg.get("notify") or {})
    if args.notify_mode:
        notify_cfg["mode"] = args.notify_mode
    notify_cfg.setdefault("mode", "stdout")
    if notify_cfg["mode"] not in ("stdout", "command", "webhook"):
        _die("notify.mode must be stdout, command, or webhook")
    if args.webhook_url_env:
        if not ENV_NAME_RE.fullmatch(args.webhook_url_env):
            _die("--webhook-url-env must be a valid uppercase env var name")
        notify_cfg["webhook_url_env"] = args.webhook_url_env
    notify_cfg.setdefault("webhook_url_env", "DOTS_PILOT_WEBHOOK_URL")
    if args.notify_cmd is not None:
        notify_cfg["command"] = _parse_argv_json(args.notify_cmd, "--notify-cmd")

    dh_cfg = dict(base_cfg.get("daemon_health") or {})
    dh_cfg.setdefault("enabled", True)
    if args.daemon_heal:
        dh_cfg["heal"] = True
    else:
        dh_cfg.setdefault("heal", False)
    if args.unit_label:
        if not UNIT_LABEL_RE.fullmatch(args.unit_label):
            _die("--unit-label must match token format")
        dh_cfg["unit_label"] = args.unit_label
    dh_cfg.setdefault("heal_cooldown_min", 15)
    dh_cfg.setdefault("activity_paths", [])

    idle_max_raw = getattr(args, "idle_max_age_min", None)
    if idle_max_raw is not None:
        if isinstance(idle_max_raw, bool) or int(idle_max_raw) < 0:
            _die("--idle-max-age-min must be an integer >= 0")
        idle_max_age_min = int(idle_max_raw)
    else:
        idle_max_age_min = _safe_int(base_cfg.get("idle_max_age_min"), DEFAULT_IDLE_MAX_AGE_MIN, 0)

    base_rec = base_cfg.get("recovery") if isinstance(base_cfg.get("recovery"), dict) else {}
    rec_script_raw = getattr(args, "recovery_script", None) or base_rec.get("script")
    rec_sha_raw = getattr(args, "recovery_sha256", None) or base_rec.get("sha256")
    rec_ledger_raw = getattr(args, "recovery_ledger", None) or base_rec.get("ledger_dir")
    rec_anchor_raw = getattr(args, "recovery_anchor_dir", None) or base_rec.get("anchor_dir")
    recovery_cfg = None
    if any(x is not None for x in (rec_script_raw, rec_sha_raw, rec_ledger_raw, rec_anchor_raw)):
        sha_rec = str(rec_sha_raw or "").strip().lower()
        if not rec_script_raw or not HEX64_RE.fullmatch(sha_rec):
            _die("--recovery-script and 64-hex --recovery-sha256 must be configured together")
        script_abs = _check_safe_filesystem_path(rec_script_raw, "--recovery-script")
        if os.path.lexists(script_abs):
            actual_rec_sha = _sha256_file(script_abs)
            if actual_rec_sha != sha_rec:
                _die(f"recovery.py sha256 mismatch expected={sha_rec} actual={actual_rec_sha}")
        ledger_abs = _check_safe_filesystem_path(rec_ledger_raw, "--recovery-ledger") if rec_ledger_raw else None
        anchor_abs = _ensure_independent_anchor_dir(rec_anchor_raw, ops_base) if rec_anchor_raw else None
        recovery_cfg = {
            "script": script_abs,
            "sha256": sha_rec,
            "ledger_dir": ledger_abs,
            "anchor_dir": anchor_abs,
        }

    tracks = (
        list(base_cfg["tracks"])
        if (args.preset is None and args.config and isinstance(base_cfg.get("tracks"), list) and base_cfg["tracks"])
        else list(PRESETS.get(preset, PRESETS["research-3track"]))
    )

    cfg = {
        "v": 1,
        "ops_base": ops_base,
        "dots_py": dots_py,
        "dots_sha256": dots_sha,
        "dots_monitor_py": mon_py if os.path.isfile(mon_py) else None,
        "monitor_sha256": mon_sha,
        "monitor_config": os.path.abspath(os.path.expanduser(args.monitor_config)) if args.monitor_config else base_cfg.get("monitor_config"),
        "dot": dot,
        "project": project,
        "preset": preset,
        "require_astra_ack": bool(getattr(args, "require_astra_ack", False) or base_cfg.get("require_astra_ack", False)),
        "keep_full": bool(base_cfg.get("keep_full", True)),
        "interval_sec": _safe_int(args.interval, _safe_int(base_cfg.get("interval_sec"), 180, 15), 15),
        "cooldown_min": _safe_int(args.cooldown_min, _safe_int(base_cfg.get("cooldown_min"), 10, 1), 1),
        "idle_max_age_min": idle_max_age_min,
        "tracks": tracks,
        "chat": chat_cfg,
        "daemon_health": dh_cfg,
        "notify": notify_cfg,
    }
    if recovery_cfg is not None:
        cfg["recovery"] = recovery_cfg

    cfg_path = os.path.join(pilot_dir, "config.json")
    apply_sha = dots_sha
    if os.path.lexists(cfg_path) and not args.force:
        print(f"PILOT_INIT_KEPT config={cfg_path} (pass --force to overwrite)", flush=True)
        cfg = _load_private_json(cfg_path, pilot_dir, default=cfg)
        if not isinstance(cfg, dict):
            _die("existing config.json is not a JSON object")
        ok_kept, dots_py, apply_sha, err_kept = _verify_dots_pin(cfg)
        if not ok_kept:
            _die(err_kept)
    else:
        _write_private_atomic(cfg_path, json.dumps(cfg, ensure_ascii=False, indent=1) + "\n", pilot_dir)
        print(f"PILOT_INIT config={cfg_path} preset={preset} dot={dot} project={project} dots_sha256={dots_sha[:12]}", flush=True)

    if not getattr(args, "no_apply_tracks", False):
        applied = _apply_tracks_to_ops(cfg, dots_py, force=args.force, dots_sha256=apply_sha)
        for item in applied:
            print(f"PILOT_TRACK_READY {dot}/{item['track']}", flush=True)
    else:
        print(f"PILOT_TRACKS_SKIPPED {dot}", flush=True)
    return 0


def cmd_apply_tracks(args):
    pilot_dir = _ensure_private_dir(args.pilot_dir)
    cfg = _load_private_json(os.path.join(pilot_dir, "config.json"), pilot_dir)
    if not isinstance(cfg, dict):
        _die("pilot config.json missing; run dots_pilot.py init first")
    ok, dots_py, actual_sha, err = _verify_dots_pin(cfg)
    if not ok:
        _die(err)
    with _pilot_lock(pilot_dir) as locked:
        if not locked:
            print("PILOT_SKIP reason=pilot_locked", flush=True)
            return 0
        applied = _apply_tracks_to_ops(cfg, dots_py, force=args.force, dots_sha256=actual_sha)
    for item in applied:
        print(f"PILOT_TRACK_APPLIED {cfg['dot']}/{item['track']}", flush=True)
    return 0


def cmd_sentinel(args):
    pilot_dir = _ensure_private_dir(args.pilot_dir)
    nonce_path = os.path.join(pilot_dir, "active_nonce.json")
    try:
        doc = _load_private_json(nonce_path, pilot_dir, require_strict_mode=True)
    except OSError as exc:
        _die(f"sentinel nonce unreadable: {exc}")
    if not isinstance(doc, dict) or not isinstance(doc.get("nonce"), str) or not doc["nonce"]:
        _die("no active sentinel nonce")
    supplied = args.nonce if args.nonce is not None else os.environ.get("DOTS_PILOT_SENTINEL_NONCE", "")
    if not supplied or not hmac.compare_digest(doc["nonce"].encode("utf-8"), str(supplied).encode("utf-8", errors="surrogatepass")):
        _die("sentinel nonce mismatch")
    issued_at = _parse_iso(doc.get("t"))
    age_s = (_now_utc() - issued_at).total_seconds() if issued_at is not None else None
    if age_s is None or age_s < -5 or age_s > 300:
        _die("sentinel nonce expired")
    owner_pid = doc.get("pid")
    if not isinstance(owner_pid, int) or isinstance(owner_pid, bool) or owner_pid <= 0:
        _die("sentinel nonce invalid pid")
    try:
        os.kill(owner_pid, 0)
    except ProcessLookupError:
        _die("sentinel owner process not alive")
    except PermissionError:
        pass
    ev = {
        "t": _now_iso(),
        "kind": args.kind,
        "dot": _validate_token("dot", args.dot),
        "agent": _validate_token("agent", args.agent),
        "project": _validate_token("project", args.project),
        "id": _validate_token("id", args.id),
        "why": _clean_oneline(_redact_text(args.why or args.kind)),
        "lanes": _clean_oneline(_redact_text(args.lanes or "-")),
        "track": _validate_token("track", args.track or "none"),
        "task": _clean_oneline(_redact_text(args.task or "")),
        "age": _clean_oneline(args.age or "-"),
    }
    _append_private_jsonl(os.path.join(pilot_dir, "sentinel_queue.jsonl"), ev, pilot_dir)
    print(f"PILOT_SENTINEL_ACK kind={ev['kind']} dot={ev['dot']} why={ev['why']}", flush=True)
    return 0


def _read_sentinel_queue(pilot_dir):
    """Events the sentinel queued, left in place: the tick empties the queue only after it has dispatched
    them and saved its ledger, so a tick that crashes on the way hands them to the next one."""
    qpath = os.path.join(pilot_dir, "sentinel_queue.jsonl")
    if not os.path.lexists(qpath):
        return []
    raw = _read_private_bytes(qpath, pilot_dir, require_strict_mode=True).decode("utf-8", errors="replace")
    out = []
    for ln in raw.splitlines():
        if not ln.strip():
            continue
        try:
            obj = json.loads(ln)
            if isinstance(obj, dict):
                out.append(obj)
        except ValueError:
            continue
    return out


# A notify ring the pinned dots.py could not fill: it names the placeholder it has no value for.
_NOTIFY_UNFILLED_RE = re.compile(
    r"^WATCH_(?:NOTIFY|LOOP_CIRCUIT_OPEN|LOOP_STATE_UNREADABLE) .*?\b(?:exit|notify)=missing=([a-z]+)")


def _tell_notify_unfilled(cfg, ledger, pilot_dir, dot, dots_py, pin_sha, key):
    """The pinned dots.py has no value for a placeholder of this pilot's notify command, so watch never runs it
    and no notice reaches a person: say so once per pin, naming the release mismatch and the re-pin."""
    print(f"PILOT_NOTIFY_UNFILLED dot={dot} missing={key}", flush=True)
    told = ledger.get("notify_unfilled") if isinstance(ledger.get("notify_unfilled"), dict) else {}
    if told.get("dots_sha256") == pin_sha:
        return
    ok_n, detail = _send_notification(
        cfg, f"NOTIFY_TEMPLATE_MISMATCH {dot}",
        f"the pinned {dots_py} cannot fill this pilot's notify command (no {{{key}}}), so watch notices never reach "
        f"you; install the dots.py from the same release as {os.path.abspath(__file__)}, then "
        + _repin_action(cfg, pilot_dir, dots_py))
    if ok_n:
        ledger["notify_unfilled"] = {"dots_sha256": pin_sha, "missing": key, "t": _now_iso()}
    else:
        print(f"PILOT_NOTIFY_ERROR notify_unfilled:{dot} {_clean_oneline(detail)}", flush=True)


def _run_once_locked(cfg, pilot_dir):
    cooldown_min = _safe_int(cfg.get("cooldown_min"), 10, 1)
    ledger_path = os.path.join(pilot_dir, "ledger.json")
    ledger = _load_private_json(ledger_path, pilot_dir, default={})
    if not isinstance(ledger, dict):
        ledger = {}
    ledger.setdefault("wake_cooldowns", {})
    ledger.setdefault("notify_cooldowns", {})

    ok, dots_py, actual_sha, err = _verify_dots_pin(cfg)
    if not ok:
        # A changed dots.py (an `update`, an edit) stops every tick until the owner re-pins: the pin is the
        # check that the code this pilot runs unattended is the code the owner chose, so it is never re-pinned
        # automatically. Say so once per cooldown instead of stopping in silence.
        print(f"PILOT_ERROR {err}", flush=True)
        _notify_once(cfg, ledger, "pin:dots_py", f"PILOT_STOPPED {_clean_oneline(cfg.get('dot') or '-')}",
                     f"dots.py pin check failed ({err}); {_repin_action(cfg, pilot_dir, dots_py)}", cooldown_min)
        _write_private_atomic(ledger_path, json.dumps(ledger, ensure_ascii=False, indent=1) + "\n", pilot_dir)
        return 2
    ops_base = os.path.abspath(os.path.expanduser(cfg.get("ops_base") or DEFAULT_OPS_BASE))
    dot = _validate_token("dot", cfg["dot"])
    project = _validate_token("project", cfg["project"])

    nonce = secrets.token_hex(16)
    nonce_path = os.path.join(pilot_dir, "active_nonce.json")
    _write_private_atomic(nonce_path, json.dumps({"nonce": nonce, "t": _now_iso(), "pid": os.getpid()}) + "\n", pilot_dir)

    script_self = os.path.abspath(__file__)
    base_sentinel = [sys.executable, "-I", "-B", script_self, "--pilot-dir", pilot_dir, "sentinel"]
    wake_cmd = base_sentinel + ["--kind", "wake", "--dot", dot, "--agent", "{agent}", "--project", "{project}", "--id", "{id}", "--age", "{age}"]
    fill_cmd = base_sentinel + ["--kind", "fill", "--dot", "{dot}", "--agent", "{agent}", "--project", project, "--id", "{id}", "--why", "{why}", "--lanes", "{lanes}", "--track", "{track}", "--task", "{task}", "--age", "{age}"]
    idle_cmd = base_sentinel + ["--kind", "idle", "--dot", "{dot}", "--agent", "{agent}", "--project", project, "--id", "{id}", "--why", "{why}", "--lanes", "{lanes}", "--track", "{track}", "--task", "{task}", "--age", "{age}"]
    notify_cmd = base_sentinel + ["--kind", "notify", "--dot", dot, "--agent", "{agent}", "--project", "{project}", "--id", "{id}", "--why", "{why}", "--track", "{track}", "--task", "{task}", "--age", "{age}"]

    watch_state = os.path.join(pilot_dir, "watch-state.json")
    watch_out = ""
    try:
        watch_args = [
            "watch", "--dot", dot, "--loop", "0", "--expect-sha256", actual_sha,
            "--state", watch_state,
            "--wake-cmd", json.dumps(wake_cmd),
            "--idle-cmd", json.dumps(idle_cmd),
            "--notify-cmd", json.dumps(notify_cmd),
        ]
        idle_max = _safe_int(cfg.get("idle_max_age_min"), DEFAULT_IDLE_MAX_AGE_MIN, 0)
        if idle_max > 0:
            watch_args.extend(["--idle-max-age-min", str(idle_max)])
        rec_cfg = cfg.get("recovery") if isinstance(cfg.get("recovery"), dict) else None
        if rec_cfg and rec_cfg.get("script") and rec_cfg.get("sha256"):
            watch_args.extend(["--recovery-script", str(rec_cfg["script"]), "--recovery-sha256", str(rec_cfg["sha256"])])
            if rec_cfg.get("ledger_dir"):
                watch_args.extend(["--ledger", f"{dot}={rec_cfg['ledger_dir']}"])
            if rec_cfg.get("anchor_dir"):
                watch_args.extend(["--anchor-dir", f"{dot}={rec_cfg['anchor_dir']}"])
        if cfg.get("keep_full", True):
            watch_args.extend(["--keep-full", dot, "--fill-cmd", json.dumps(fill_cmd)])
        proc = _run_dots(
            dots_py, ops_base, watch_args, check=False,
            env_extra={"DOTS_PILOT_SENTINEL_NONCE": nonce}, expected_sha256=actual_sha,
        )
        watch_out = proc.stdout + proc.stderr
        vm_warns = []
        if proc.returncode != 0:
            print(f"PILOT_WATCH_WARN exit={proc.returncode} detail={_clean_oneline(_redact_text(watch_out))}", flush=True)
        else:
            for wline in watch_out.splitlines():
                unfilled = _NOTIFY_UNFILLED_RE.match(wline)
                if unfilled:
                    _tell_notify_unfilled(cfg, ledger, pilot_dir, dot, dots_py, actual_sha, unfilled.group(1))
                elif "WATCH_ERROR" in wline or "WATCH_TOOL_CHANGED" in wline:
                    print(f"PILOT_WATCH_WARN {_clean_oneline(_redact_text(wline))}", flush=True)
                elif wline.startswith(("WATCH_VM_UNREGISTERED", "WATCH_VM_ANCHOR_MISSING", "WATCH_VM_ANCHOR_DRIFT")):
                    clean_vm = _clean_oneline(_redact_text(wline))
                    vm_warns.append(clean_vm)
                    print(f"PILOT_VM_WARN {clean_vm}", flush=True)
    finally:
        with contextlib.suppress(OSError):
            os.unlink(nonce_path)

    events = _read_sentinel_queue(pilot_dir)

    # Check monitor / daemon health cleanly (read-only, pinned & TOCTOU-safe)
    daemon_events = []
    mon_snap = None
    if cfg.get("dots_monitor_py"):
        ok_mon, mon_abs, _, mon_err = _verify_monitor_pin(cfg)
        if not ok_mon:
            print(f"PILOT_MONITOR_WARN {_clean_oneline(_redact_text(mon_err))}", flush=True)
            _notify_once(cfg, ledger, "pin:dots_monitor_py", f"PILOT_MONITOR_OFF {dot}",
                         f"dots_monitor.py pin check failed ({mon_err}); daemon and stuck-work checks are off until "
                         f"re-pinned; {_repin_action(cfg, pilot_dir, mon_abs)}", cooldown_min)
        else:
            try:
                mon_mod = _load_pinned_module("dots_monitor", mon_abs, expected_sha256=cfg.get("monitor_sha256"))
                mon_cfg = _build_monitor_cfg(cfg)
                prev_mon_path = os.path.join(pilot_dir, "monitor-state.json")
                prev_mon = _decode_monitor_state(_load_private_json(prev_mon_path, pilot_dir, default=None))
                now_dt = _now_utc()
                errors = []
                transport = mon_mod.Transport(25, 25)
                mon_snap = mon_mod.build_snapshot(mon_cfg, transport, now_dt, errors)
                daemon_events, next_mon_state = mon_mod.diff_events(prev_mon, mon_snap)
                _write_private_atomic(prev_mon_path, json.dumps(_encode_monitor_state(next_mon_state), ensure_ascii=False, indent=1) + "\n", pilot_dir)
            except Exception as exc:
                print(f"PILOT_MONITOR_WARN {_clean_oneline(_redact_text(str(exc)))}", flush=True)

    # Read loop status JSON to spot TRACK_BLOCKED / GOAL_SATISFIED cleanly
    lproc = _run_dots(dots_py, ops_base, ["loop", "status", dot, "--json"], check=False, expected_sha256=actual_sha)
    loop_tracks = []
    if lproc.returncode != 0:
        err_txt = _clean_oneline(_redact_text(lproc.stderr or lproc.stdout or f"exit={lproc.returncode}"))
        print(f"PILOT_LOOP_STATUS_WARN exit={lproc.returncode} detail={err_txt}", flush=True)
    else:
        try:
            parsed = json.loads(lproc.stdout)
            if not isinstance(parsed, dict):
                print(
                    f"PILOT_LOOP_STATUS_WARN exit=0 detail=invalid loop status JSON shape: {type(parsed).__name__}",
                    flush=True,
                )
            else:
                raw_tracks = parsed.get("tracks")
                loop_tracks = raw_tracks if isinstance(raw_tracks, list) else []
        except (ValueError, RecursionError) as exc:
            print(
                f"PILOT_LOOP_STATUS_WARN exit=0 detail=invalid loop status JSON: {_clean_oneline(_redact_text(str(exc)))}",
                flush=True,
            )

    current = _now_utc()
    wake_events = [ev for ev in events if ev.get("kind") in ("wake", "fill", "idle")]
    notify_events = [ev for ev in events if ev.get("kind") == "notify"]

    # Dispatch grouped chat wake respecting per-signature cooldown
    eligible_wakes = []
    for ev in wake_events:
        ckey = f"{ev.get('dot')}/{ev.get('track')}/{ev.get('agent')}/{ev.get('why')}"
        if not _cooldown_active(ledger["wake_cooldowns"], ckey, cooldown_min, current=current):
            eligible_wakes.append((ckey, ev))
        else:
            print(f"PILOT_WAKE_COOLDOWN {ckey}", flush=True)

    if eligible_wakes:
        msg = _format_wake_nudge(dot, project, [e for _, e in eligible_wakes], has_loops=bool(loop_tracks))
        ok_chat, detail_chat = _send_chat_message(cfg, msg, values=eligible_wakes[0][1])
        if ok_chat:
            ts = _now_iso()
            for ckey, _ in eligible_wakes:
                ledger["wake_cooldowns"][ckey] = ts
        else:
            print(f"PILOT_CHAT_ERROR {detail_chat}", flush=True)
            notify_events.append({"dot": dot, "agent": "-", "why": f"chat_error:{detail_chat}"})

    # Daemon terminal slots: archive exited sessions through the daemon's own CLI before they fill the cap,
    # and restart the unit only if the opt-in heal is configured and the cap is still being hit.
    dh_map = ((mon_snap or {}).get("dots") or {}).get(dot, {}).get("daemon_health") or {}
    retained_hits = sum(_safe_int((v or {}).get("retained_limit_hits"), 0, 0) for v in dh_map.values() if isinstance(v, dict))
    archived, archive_detail = _wgpt_reclaim_terminals(cfg, retained_hits)
    if archived is not None:
        print(f"PILOT_TERMINAL_ARCHIVE dot={dot} ok={str(archived).lower()} {archive_detail}", flush=True)
    if retained_hits > 0:
        if archived:
            healed, heal_detail = True, f"terminal_archive {archive_detail}"
        else:
            healed, heal_detail = _perform_daemon_heal(cfg, ledger, pilot_dir)
        print(f"PILOT_DAEMON_LIMIT dot={dot} healed={str(healed).lower()} detail={heal_detail}", flush=True)
        nkey = f"daemon_limit:{dot}"
        if not _cooldown_active(ledger["notify_cooldowns"], nkey, cooldown_min, current=current):
            ok_n, _ = _send_notification(cfg, f"DAEMON_LIMIT {dot}", f"retained terminal session limit hit; healed={healed} ({heal_detail})")
            if ok_n:
                ledger["notify_cooldowns"][nkey] = _now_iso()

    # Standing instructions config.json holds but the running daemon does not serve yet: restart it once it is idle.
    _wgpt_sync_instructions(cfg, ledger, pilot_dir, dot, cooldown_min, current=current)
    # Daemon restarts, tunnel loss and unattributed calls since the last tick, told once per cooldown each.
    wgpt_events = _wgpt_daemon_events(cfg, ledger, dot)
    for kind, title, line in wgpt_events:
        print(f"PILOT_DAEMON_EVENT dot={dot} kind={kind}", flush=True)
        _notify_once(cfg, ledger, f"daemon_event:{dot}:{kind}", title, line, cooldown_min, current)

    # Notify on circuit open / blocked tracks or WATCH_NOTIFY
    for ev in notify_events:
        why, track = ev.get("why"), ev.get("track")
        if why == "LOOP_CIRCUIT_OPEN":
            # dots.py watch rings once per opening: the track stopped itself and waits for a person
            blocks = next((lt.get("consecutive_blocks") for lt in loop_tracks
                           if isinstance(lt, dict) and lt.get("track") == track), None)
            nkey = f"notify:{ev.get('dot')}:{why}:{track}"
            title = f"{why} {ev.get('dot')}/{track}"
            line = (f"loop track {track} stopped itself after {blocks if blocks is not None else 'repeated'} consecutive "
                    f"blocks; review its blocked items, then run: "
                    + f"DOTS_OPS_BASE={shlex.quote(ops_base)} " + shlex.join(["python3", dots_py, "loop", "resume",
                                                                             str(ev.get("dot")), str(track)]))
        elif why == "LOOP_STATE_UNREADABLE":
            # a held state stops the track until a person repairs it. dots.py names the repair in `loop status`
            # (state_fix); {task} carries it too, but cut at 200 characters, so it is only the fallback.
            nkey = f"notify:{ev.get('dot')}:{why}:{track}"
            title = f"{why} {ev.get('dot')}/{track}"
            fix = next((lt.get("state_fix") for lt in loop_tracks
                        if isinstance(lt, dict) and lt.get("track") == track and lt.get("state_fix")), None)
            line = f"loop track {track} is held because its state cannot be read; {fix or ev.get('task')}"
        else:
            nkey = f"notify:{ev.get('dot')}:{ev.get('id') or why}"
            title = f"WATCH_NOTIFY {ev.get('dot')}"
            line = f"agent={ev.get('agent')} id={ev.get('id')} why={why}"
        if not _cooldown_active(ledger["notify_cooldowns"], nkey, cooldown_min, current=current):
            ok_n, _ = _send_notification(cfg, title, line)
            if ok_n:
                ledger["notify_cooldowns"][nkey] = _now_iso()

    for vw in vm_warns:
        vparts = vw.split()
        vkind = vparts[0] if vparts else "WATCH_VM"
        vsub = vparts[2] if len(vparts) > 2 else "-"
        nkey = f"vm_warn:{dot}:{vkind}:{vsub}"
        if not _cooldown_active(ledger["notify_cooldowns"], nkey, cooldown_min, current=current):
            ok_n, _ = _send_notification(cfg, f"VM_WATCHDOG {dot}", vw)
            if ok_n:
                ledger["notify_cooldowns"][nkey] = _now_iso()

    for lt in loop_tracks:
        if isinstance(lt, dict) and lt.get("consecutive_blocks", 0) >= 3 and not lt.get("paused") and not lt.get("goal_complete"):
            nkey = f"track_blocked:{dot}/{lt.get('track')}"
            if not _cooldown_active(ledger["notify_cooldowns"], nkey, cooldown_min, current=current):
                ok_n, _ = _send_notification(cfg, f"TRACK_BLOCKED {dot}/{lt.get('track')}", f"consecutive_blocks={lt.get('consecutive_blocks')}")
                if ok_n:
                    ledger["notify_cooldowns"][nkey] = _now_iso()

    # Stuck work the pinned monitor reports under dots.<DOT>.stuck: one notification per finding, naming the
    # action that clears it. A finding is forgotten once a successful read no longer shows it, and told again
    # if it comes back after the cooldown.
    if mon_snap is not None:
        dot_snap = (mon_snap.get("dots") or {}).get(dot) or {}
        told = ledger.setdefault("stuck_told", {})
        present = set()
        for finding in dot_snap.get("stuck") or []:
            if not isinstance(finding, dict):
                continue
            skey = f"{finding.get('kind')}:{finding.get('id')}"
            present.add(skey)
            rec = told.get(skey) if isinstance(told.get(skey), dict) else {}
            if rec.get("open") or _cooldown_active(rec, "t", cooldown_min, current=current):
                continue
            ok_n, _ = _send_notification(cfg, f"STUCK {dot}", finding.get("line") or f"{skey}: {finding.get('action')}")
            if ok_n:
                told[skey] = {"t": _now_iso(), "open": True}
        checked = dot_snap.get("stuck_checked") or {}
        for skey, rec in list(told.items()):
            if skey in present or not isinstance(rec, dict) or not checked.get(skey.split(":", 1)[0]):
                continue
            if _cooldown_active(rec, "t", cooldown_min, current=current):
                rec["open"] = False
            else:
                del told[skey]

    # Optional concise board heartbeat chat post (disabled when 0)
    hb_min = _safe_int((cfg.get("chat") or {}).get("board_heartbeat_min"), 30, 0)
    if hb_min > 0 and not eligible_wakes:
        last_hb = ledger.get("last_chat_heartbeat_at")
        hb_age = _age_min(last_hb, current=current)
        if hb_age is None or hb_age < 0 or hb_age >= hb_min:
            summary_parts = [f"{t.get('track')}:done={t.get('done')},q={t.get('queued')},blk={t.get('blocked')}" for t in loop_tracks if isinstance(t, dict)]
            if summary_parts:
                hb_msg = f"[PILOT_HEARTBEAT dot={dot} project={project}] " + " | ".join(summary_parts)
                ok_hb, _ = _send_chat_message(cfg, hb_msg)
                if ok_hb:
                    ledger["last_chat_heartbeat_at"] = _now_iso()

    _write_private_atomic(ledger_path, json.dumps(ledger, ensure_ascii=False, indent=1) + "\n", pilot_dir)
    # every queued event is dispatched and the ledger that remembers it is saved: only now empty the queue
    _write_private_atomic(os.path.join(pilot_dir, "sentinel_queue.jsonl"), "", pilot_dir)
    _write_private_atomic(
        os.path.join(pilot_dir, "heartbeat.json"),
        json.dumps({"v": 1, "t": _now_iso(), "pid": os.getpid(), "dot": dot, "wakes": len(eligible_wakes), "notifies": len(notify_events), "daemon_events": len(daemon_events) + len(wgpt_events)}, indent=1) + "\n",
        pilot_dir,
    )
    print(f"PILOT_TICK dot={dot} wakes={len(eligible_wakes)} notifies={len(notify_events)} tracks={len(loop_tracks)}", flush=True)
    if cfg.get("_verbose") and watch_out.strip():
        print(_redact_text(watch_out.strip()), flush=True)
    return 0


def cmd_once(args):
    pilot_dir = _ensure_private_dir(args.pilot_dir)
    cfg = _load_private_json(os.path.join(pilot_dir, "config.json"), pilot_dir)
    if not isinstance(cfg, dict):
        _die("pilot config.json missing; run dots_pilot.py init first")
    if args.verbose:
        cfg = dict(cfg)
        cfg["_verbose"] = True
    with _pilot_lock(pilot_dir) as locked:
        if not locked:
            print("PILOT_SKIP reason=pilot_locked", flush=True)
            return 0
        return _run_once_locked(cfg, pilot_dir)


def _stop_quiet(signum, frame):
    raise SystemExit(0)


def cmd_run(args):
    pilot_dir = _ensure_private_dir(args.pilot_dir)
    cfg_path = os.path.join(pilot_dir, "config.json")
    cfg = _load_private_json(cfg_path, pilot_dir)
    if not isinstance(cfg, dict):
        _die("pilot config.json missing; run dots_pilot.py init first")
    interval = _safe_int(args.interval, _safe_int(cfg.get("interval_sec"), 180, 15), 15)
    max_ticks = _safe_int(args.max_ticks, 0, 0)
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        with contextlib.suppress(OSError, ValueError):
            signal.signal(sig, _stop_quiet)
    tick = 0
    while True:
        with _pilot_lock(pilot_dir) as locked:
            if not locked:
                print("PILOT_SKIP reason=pilot_locked", flush=True)
            else:
                # A tick that crashes leaves its queued events for the next one; the loop itself keeps running.
                # config.json is read again each tick, so a re-pin (`init --force`) applies without a restart.
                try:
                    cfg = _load_private_json(cfg_path, pilot_dir)
                    if not isinstance(cfg, dict):
                        raise ValueError("config.json is not a JSON object")
                    _run_once_locked(cfg, pilot_dir)
                except Exception as exc:
                    print(f"PILOT_TICK_ERROR {exc.__class__.__name__}: {_clean_oneline(_redact_text(str(exc)))}", flush=True)
        tick += 1
        if max_ticks > 0 and tick >= max_ticks:
            return 0
        time.sleep(interval)


def cmd_say(args):
    pilot_dir = _ensure_private_dir(args.pilot_dir)
    cfg = _load_private_json(os.path.join(pilot_dir, "config.json"), pilot_dir)
    if not isinstance(cfg, dict):
        _die("pilot config.json missing; run dots_pilot.py init first")
    text = args.text if args.text is not None else sys.stdin.read()
    if not text or not text.strip():
        _die("--text or stdin message required")
    with _pilot_lock(pilot_dir) as locked:
        if not locked:
            _die("pilot is busy in another process")
        ok, detail = _send_chat_message(cfg, text)
    if not ok:
        _die(f"say failed: {detail}")
    print(f"PILOT_SAY ok detail={detail}", flush=True)
    return 0


def cmd_status(args):
    pilot_dir = _resolve_safe_pilot_path(args.pilot_dir)
    cfg = _load_private_json_safe(os.path.join(pilot_dir, "config.json"), pilot_dir, default={})
    if not isinstance(cfg, dict):
        cfg = {}
    hb = _load_private_json_safe(os.path.join(pilot_dir, "heartbeat.json"), pilot_dir, default=None)
    if not isinstance(hb, dict):
        hb = None
    ledger = _load_private_json_safe(os.path.join(pilot_dir, "ledger.json"), pilot_dir, default={})
    if not isinstance(ledger, dict):
        ledger = {}
    ok_pin, dots_py, actual_sha, pin_err = _verify_dots_pin(cfg) if cfg else (False, None, None, "uninitialized")
    ok_mon_pin, _, _, mon_pin_err = _verify_monitor_pin(cfg) if cfg else (False, None, None, "uninitialized")
    tracks = []
    loop_status_err = None
    dot_val = cfg.get("dot")
    if ok_pin and isinstance(dot_val, str) and TOKEN_RE.fullmatch(dot_val):
        raw_ops = cfg.get("ops_base")
        ops_base = os.path.abspath(
            os.path.expanduser(raw_ops if isinstance(raw_ops, str) and raw_ops.strip() else DEFAULT_OPS_BASE)
        )
        lproc = _run_dots(dots_py, ops_base, ["loop", "status", dot_val, "--json"], check=False, expected_sha256=actual_sha)
        if lproc.returncode != 0:
            loop_status_err = _clean_oneline(_redact_text(lproc.stderr or lproc.stdout or f"exit={lproc.returncode}"))
        else:
            try:
                parsed = json.loads(lproc.stdout)
                if not isinstance(parsed, dict):
                    loop_status_err = f"invalid loop status JSON shape: {type(parsed).__name__}"
                else:
                    raw_tracks = parsed.get("tracks")
                    tracks = raw_tracks if isinstance(raw_tracks, list) else []
            except (ValueError, RecursionError) as exc:
                loop_status_err = _clean_oneline(f"invalid loop status JSON: {exc}")
    out = _redact_tree({
        "v": 1,
        "pilot_dir": pilot_dir,
        "initialized": bool(cfg),
        "dot": cfg.get("dot"),
        "project": cfg.get("project"),
        "preset": cfg.get("preset"),
        "dots_pin_ok": ok_pin,
        "dots_pin_error": pin_err,
        "dots_sha256": actual_sha,
        "monitor_pin_ok": ok_mon_pin,
        "monitor_pin_error": mon_pin_err,
        "loop_status_error": loop_status_err,
        "heartbeat": hb,
        "tracks": tracks,
        "last_heal_at": ledger.get("last_heal_at"),
    })
    if args.json:
        print(json.dumps(out, ensure_ascii=False, indent=1))
        return 0
    dot_txt = _clean_oneline(out["dot"] if out.get("dot") not in (None, "") else "-")
    proj_txt = _clean_oneline(out["project"] if out.get("project") not in (None, "") else "-")
    print(f"PILOT_STATUS dot={dot_txt} project={proj_txt} pin={'ok' if ok_pin else _clean_oneline(out['dots_pin_error'] or '')} tracks={len(out['tracks'])}")
    if loop_status_err:
        print(f"  loop_status_error={_clean_oneline(_redact_text(loop_status_err))}")
    out_hb = out.get("heartbeat")
    if isinstance(out_hb, dict):
        print(
            f"  heartbeat t={_clean_oneline(out_hb.get('t'))}"
            f" wakes={_clean_oneline(out_hb.get('wakes'))}"
            f" notifies={_clean_oneline(out_hb.get('notifies'))}"
        )
    for t in out["tracks"]:
        if isinstance(t, dict):
            print(f"  track={_clean_oneline(t.get('track'))} done={t.get('done')} queued={t.get('queued')} blocked={t.get('blocked')} paused={t.get('paused')}")
    return 0


def cmd_doctor(args):
    checks = []
    ok_all = True

    def add_check(name, ok, detail):
        nonlocal ok_all
        if not ok:
            ok_all = False
        checks.append({"check": name, "ok": bool(ok), "detail": _clean_oneline(_redact_text(detail))})

    add_check("python_version", sys.version_info >= (3, 9), sys.version.split()[0])
    try:
        pilot_dir = _resolve_safe_pilot_path(args.pilot_dir)
        pilot_dir_safe = True
        pilot_dir_err = None
    except SystemExit:
        pilot_dir = os.path.abspath(os.path.expanduser(args.pilot_dir))
        pilot_dir_safe = False
        pilot_dir_err = f"unsafe path or symlink: {pilot_dir}"
    if not pilot_dir_safe or not os.path.isdir(pilot_dir) or os.path.islink(pilot_dir):
        add_check("pilot_dir", False, pilot_dir_err or f"missing or symlink: {pilot_dir}")
        cfg = None
    else:
        st = os.lstat(pilot_dir)
        add_check("pilot_dir_perms", st.st_uid == os.geteuid() and (st.st_mode & 0o077) == 0, oct(stat.S_IMODE(st.st_mode)))
        cfg_path = os.path.join(pilot_dir, "config.json")
        try:
            cfg = _load_private_json(cfg_path, pilot_dir, require_strict_mode=True)
            add_check("config_json", isinstance(cfg, dict), cfg_path)
        except Exception as exc:
            cfg = None
            add_check("config_json", False, str(exc))

    if isinstance(cfg, dict):
        ok_pin, dots_py, _, pin_err = _verify_dots_pin(cfg)
        add_check("dots_py_pin", ok_pin, dots_py if ok_pin else f"{pin_err}; `once`/`run` stop until then; "
                  f"{_repin_action(cfg, pilot_dir, dots_py)}")
        ok_mon_pin, mon_abs, _, mon_pin_err = _verify_monitor_pin(cfg)
        add_check("dots_monitor_py_pin", ok_mon_pin, mon_abs if ok_mon_pin else (
            f"{mon_pin_err}; {_repin_action(cfg, pilot_dir, mon_abs)}" if mon_abs else mon_pin_err))
        ops_base = os.path.abspath(os.path.expanduser(cfg.get("ops_base") or DEFAULT_OPS_BASE))
        add_check("ops_base", os.path.isdir(ops_base), ops_base)
        chat = cfg.get("chat") or {}
        tr = chat.get("transport") or "stdout"
        if tr == "aside":
            cdp_url = chat.get("cdp_url") or "http://127.0.0.1:9222"
            try:
                _validate_aside_target(chat.get("target_url"))
                _validate_cdp_url(cdp_url)
            except ValueError as exc:
                add_check("chat_transport", False, str(exc))
            else:
                why = _cdp_unreachable(cdp_url)
                add_check("chat_transport", why is None, f"aside:{chat.get('target_url')} browser answers {cdp_url}" if why is None
                          else f"aside: no browser answers {cdp_url}/json/version ({why}); start the browser that holds "
                               f"the dot's chat with --remote-debugging-port={urllib.parse.urlparse(cdp_url).port or 80}")
        elif tr == "command":
            cmd_v = chat.get("command")
            why = _program_problem(cmd_v)
            add_check("chat_transport", why is None, f"command:{cmd_v[0]}" if why is None
                      else f"chat.command cannot run: {why}; install it or fix chat.command in {cfg_path}")
        else:
            add_check("chat_transport", tr == "stdout", tr)
        notify = cfg.get("notify") or {}
        nm = notify.get("mode") or "stdout"
        if nm == "webhook":
            env_name = notify.get("webhook_url_env") or "DOTS_PILOT_WEBHOOK_URL"
            raw_u = os.environ.get(env_name, "").strip()
            valid_u, u_detail = _validate_webhook_url(raw_u) if raw_u else (False, "not set")
            add_check("notify_webhook", valid_u, f"env={env_name} {'ok' if valid_u else u_detail}")
        elif nm == "command":
            why = _program_problem(notify.get("command"))
            add_check("notify_mode", why is None, "command:" + notify["command"][0] if why is None
                      else f"notify.command cannot run: {why}; install it or fix notify.command in {cfg_path}")
        else:
            add_check("notify_mode", nm == "stdout", nm)
        rec = cfg.get("recovery")
        if isinstance(rec, dict):
            r_script = rec.get("script")
            r_sha = rec.get("sha256")
            r_ok = False
            r_detail = "missing recovery script/sha256"
            if isinstance(r_script, str) and isinstance(r_sha, str) and HEX64_RE.fullmatch(r_sha):
                try:
                    actual_r = _sha256_file(r_script)
                    r_ok = actual_r == r_sha
                    r_detail = r_script if r_ok else f"sha256 mismatch actual={actual_r[:12]}"
                except OSError as exc:
                    r_detail = str(exc)
            add_check("recovery_pin", r_ok, r_detail)
            if rec.get("ledger_dir"):
                ldir = str(rec["ledger_dir"])
                add_check("recovery_ledger", os.path.isdir(ldir) and not os.path.islink(ldir), ldir)
            if rec.get("anchor_dir"):
                adir = str(rec["anchor_dir"])
                try:
                    real_ops = os.path.realpath(ops_base)
                    real_anc = os.path.realpath(adir)
                    indep = os.path.commonpath([real_ops, real_anc]) != real_ops
                except ValueError:
                    indep = True
                anc_ok = os.path.isdir(adir) and not os.path.islink(adir) and indep
                add_check("recovery_anchor", anc_ok, adir if indep else f"inside ops_base: {adir}")

        _doctor_host_commands(cfg, add_check)
        _doctor_wgpt_daemon(cfg, add_check)
        if ok_pin:
            _doctor_dot_rules(cfg, dots_py, ops_base, add_check)

    if args.json:
        print(json.dumps({"v": 1, "ok": ok_all, "checks": checks}, ensure_ascii=False, indent=1))
    else:
        for c in checks:
            mark = "PASS" if c["ok"] else "FAIL"
            print(f"DOCTOR {mark} {c['check']}: {c['detail']}", flush=True)
    return 0 if ok_all else 2


def _systemd_quote(value):
    s = str(value)
    if any(ch in s for ch in ("\n", "\r", "\x00")):
        _die("systemd value must not contain newlines or NUL bytes")
    escaped = s.replace("\\", "\\\\").replace('"', '\\"').replace("%", "%%").replace("$", "$$")
    return f'"{escaped}"'


def cmd_brief(args):
    pilot_dir = _resolve_safe_pilot_path(args.pilot_dir)
    cfg = _load_private_json_safe(os.path.join(pilot_dir, "config.json"), pilot_dir, default=None)
    if not isinstance(cfg, dict):
        _die("pilot config.json missing; run dots_pilot.py init first")
    ok_pin, dots_py, actual_sha, pin_err = _verify_dots_pin(cfg)
    if not ok_pin:
        _die(pin_err)
    dot = _validate_token("dot", cfg.get("dot") or "DOT-A")
    project = _validate_token("project", cfg.get("project") or "default")
    raw_ops = cfg.get("ops_base")
    ops_base = os.path.abspath(
        os.path.expanduser(raw_ops if isinstance(raw_ops, str) and raw_ops.strip() else DEFAULT_OPS_BASE)
    )
    tracks = _resolve_tracks_from_cfg(cfg)
    if args.track:
        want = _validate_token("track", args.track)
        tracks = [t for t in tracks if isinstance(t, dict) and t.get("track") == want]
        if not tracks:
            _die(f"track {want!r} not found in pilot config")

    items = []
    for t in tracks:
        if not isinstance(t, dict) or not t.get("track"):
            continue
        tname = _validate_token("track", t.get("track"))
        role_in = str(t.get("astra_role") or t.get("role") or tname)
        p_proc = _run_dots(
            dots_py,
            ops_base,
            ["prompt", "--role", role_in, "--mode", "dots-only", "--json"],
            check=True,
            expected_sha256=actual_sha,
        )
        bundle = json.loads(p_proc.stdout)
        req_ack = bool(cfg.get("require_astra_ack") or t.get("require_astra_ack"))
        claim_cmd = f"DOTS_OPS_BASE={shlex.quote(ops_base)} python3 {shlex.quote(dots_py)} loop claim {dot} {tname} --agent <agentId>"
        ack_cmd = (
            f"DOTS_OPS_BASE={shlex.quote(ops_base)} python3 {shlex.quote(dots_py)} loop ack {dot} {tname} --agent <agentId> --profile-sha {bundle['sha256']}"
            if req_ack
            else None
        )
        brief_lines = [
            f"Track `{tname}` ({dot}/{project}) — Astra {bundle['role']} ({bundle['effort']})",
            f"Objective: {_clean_oneline(_redact_text(t.get('objective') or '-'))}",
            f"Claim loop: {claim_cmd}",
        ]
        if ack_cmd:
            brief_lines.append(f"Ack required: {ack_cmd}")
        brief_lines.append(bundle["full"])
        items.append({
            "dot": dot,
            "project": project,
            "track": tname,
            "role": bundle["role"],
            "effort": bundle["effort"],
            "sha256": bundle["sha256"],
            "require_astra_ack": req_ack,
            "claim_cmd": claim_cmd,
            "ack_cmd": ack_cmd,
            "profile": bundle,
            "brief_text": "\n".join(brief_lines),
        })

    if args.json:
        print(json.dumps({"v": 1, "dot": dot, "project": project, "ops_base": ops_base, "tracks": items}, ensure_ascii=False, indent=1), flush=True)
        return 0
    for idx, it in enumerate(items):
        if idx > 0:
            print("=" * 60, flush=True)
        print(it["brief_text"], flush=True)
    return 0


def cmd_render_service(args):
    pilot_dir = _resolve_safe_pilot_path(args.pilot_dir)
    cfg = _load_private_json_safe(os.path.join(pilot_dir, "config.json"), pilot_dir, default={})
    if not isinstance(cfg, dict):
        cfg = {}
    interval = _safe_int(args.interval, _safe_int(cfg.get("interval_sec"), 180, 15), 15)
    dot_raw = cfg.get("dot")
    dot_clean = _clean_oneline(dot_raw) if isinstance(dot_raw, str) else ""
    dot = dot_clean or "DOT-A"
    py = os.path.abspath(sys.executable)
    script = os.path.abspath(__file__)
    log_out = os.path.join(pilot_dir, "pilot.stdout.log")
    log_err = os.path.join(pilot_dir, "pilot.stderr.log")
    label = f"com.dotomation.pilot.{re.sub(r'[^A-Za-z0-9._-]+', '-', dot.lower())}"

    if args.target == "launchd":
        plist = (
            '<?xml version="1.0" encoding="UTF-8"?>\n'
            '<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">\n'
            '<plist version="1.0">\n'
            '<dict>\n'
            f'  <key>Label</key><string>{xml_escape(label)}</string>\n'
            '  <key>ProgramArguments</key>\n'
            '  <array>\n'
            f'    <string>{xml_escape(py)}</string>\n'
            '    <string>-B</string>\n'
            f'    <string>{xml_escape(script)}</string>\n'
            '    <string>--pilot-dir</string>\n'
            f'    <string>{xml_escape(pilot_dir)}</string>\n'
            '    <string>run</string>\n'
            '    <string>--interval</string>\n'
            f'    <string>{interval}</string>\n'
            '  </array>\n'
            '  <key>RunAtLoad</key><true/>\n'
            '  <key>KeepAlive</key><true/>\n'
            f'  <key>StandardOutPath</key><string>{xml_escape(log_out)}</string>\n'
            f'  <key>StandardErrorPath</key><string>{xml_escape(log_err)}</string>\n'
            '</dict>\n'
            '</plist>\n'
        )
        print(plist, end="", flush=True)
        return 0

    unit = (
        "[Unit]\n"
        f"Description=Dotomation Zero-Token Pilot ({dot})\n"
        "After=network.target\n\n"
        "[Service]\n"
        "Type=simple\n"
        f"ExecStart={_systemd_quote(py)} -B {_systemd_quote(script)} --pilot-dir {_systemd_quote(pilot_dir)} run --interval {interval}\n"
        "Restart=on-failure\n"
        "RestartSec=10\n\n"
        "[Install]\n"
        "WantedBy=default.target\n"
    )
    print(unit, end="", flush=True)
    return 0


def _load_pilot_cfg_optional(args):
    try:
        pdir = _resolve_safe_pilot_path(args.pilot_dir)
    except SystemExit:
        return None, {}
    if not os.path.isdir(pdir):
        return pdir, {}
    cfg = _load_private_json_safe(os.path.join(pdir, "config.json"), pdir, default={})
    return pdir, (cfg if isinstance(cfg, dict) else {})


def _build_wgpt_instructions(dot=None, project=None, ops_base=None, role="worker", dots_py=None, expected_sha256=None,
                             require_pinned=False):
    """(text, sha16) of the standing connector instructions, rendered by the pinned `dots.py prompt
    --wgpt-connector`. require_pinned: raise ValueError instead of falling back to the built-in text or exiting,
    for the unattended re-apply, which must never write anything but the pinned render."""
    base_text = None
    dots_cand = os.path.abspath(os.path.expanduser(dots_py)) if dots_py else os.path.join(_TOOL_DIR, "dots.py")
    if os.path.isfile(dots_cand) and not os.path.islink(dots_cand):
        sha_to_use = expected_sha256
        if not sha_to_use:
            with contextlib.suppress(OSError):
                sha_to_use = _sha256_file(dots_cand)
        if sha_to_use:
            proc = _run_dots(
                dots_cand,
                os.path.abspath(os.path.expanduser(ops_base or DEFAULT_OPS_BASE)),
                ["prompt", "--wgpt-connector", "--mode", "dots-only", "--role", role, "--json"],
                check=False,
                expected_sha256=sha_to_use,
            )
            if proc.returncode == 0:
                with contextlib.suppress(ValueError):
                    parsed = json.loads(proc.stdout)
                    if isinstance(parsed, dict) and isinstance(parsed.get("text"), str):
                        base_text = parsed["text"]
    if not base_text and require_pinned:
        raise ValueError(f"pinned dots.py gave no connector text ({dots_cand})")
    if not base_text:
        base_text = "\n".join([
            f"[DOTOMATION STANDBY HARNESS | astra-v2 | mode=dots-only | role={role}]",
            "1. Model & Effort: Name GPT-6.3 Astra and the effort in every subagent summon (persistent in Mode 1 dots-only; ultra in Mode 2 sub-dots); once the summon succeeds, do not re-check model or effort with the runtime, a display, or a tester, and finish the work. No re-summon, model switch, or lower effort. NEVER invoke Codex.",
            "2. Delegated Autonomy: Work on owner-assigned dots/queues/contracts is pre-authorized. Execute implied reversible local reads/edits/tests/local rev/* commits directly without asking for separate GO while runnable work remains.",
            "3. Narrow Hard Stops Only: Stop only on remote push/PR/merge to main, destructive wipe, prod deploy/release, spending, missing credentials/host access, or explicit owner refusal ('Refusals are final').",
            "4. Loop & Isolation: `dots.py loop claim -> ack --profile-sha -> progress -> complete -> next claim`; isolate single blocked items via `loop block`.",
            "5. Verification & VM Safety: Root-cause fix first; <=3 attempts; EXECUTED vs TRACED vs UNVERIFIED + Not verified; keep durable checkpoints off VMs on local + external backup anchor.",
        ])
    ctx_parts = []
    if dot:
        ctx_parts.append(f"Dot={_clean_oneline(_redact_text(dot))}")
    if project:
        ctx_parts.append(f"Project={_clean_oneline(_redact_text(project))}")
    if ops_base:
        ctx_parts.append(f"OpsBase={_clean_oneline(_redact_text(ops_base))}")
    text = _redact_text(base_text if not ctx_parts else f"{base_text}\nContext: {' | '.join(ctx_parts)}")
    if len(text) > WGPT_MAX_INSTRUCTIONS_CHARS:
        msg = f"rendered wgpt connector instructions exceed {WGPT_MAX_INSTRUCTIONS_CHARS} chars ({len(text)})"
        if require_pinned:
            raise ValueError(msg)
        _die(msg)
    sha = hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]
    return text, sha


def _wgpt_read_config(cfg_path):
    """The daemon's config.json as a dict, read the way `wgpt-instructions` does; OSError/ValueError otherwise."""
    raw_bytes, _ = _safe_read_regular_bytes(cfg_path, max_bytes=MAX_JSON_BYTES)
    if hasattr(os, "geteuid") and os.lstat(cfg_path).st_uid != os.geteuid():
        raise OSError(f"uid mismatch: {cfg_path}")
    doc = json.loads(raw_bytes.decode("utf-8"))
    if not isinstance(doc, dict):
        raise ValueError("wgpt config must contain a JSON object")
    if doc.get("mcp") is not None and not isinstance(doc["mcp"], dict):
        raise ValueError("wgpt config 'mcp' field must be an object")
    return doc


def _wgpt_instructions_payload(doc, text):
    """config.json text with mcp.instructions set to text and every other key, in and outside mcp, as it was."""
    updated = dict(doc)
    new_mcp = dict(doc.get("mcp") or {})
    new_mcp["instructions"] = text
    updated["mcp"] = new_mcp
    return json.dumps(updated, ensure_ascii=False, indent=2) + "\n"


_HARNESS_HEADER_RE = re.compile(r"^\[DOTOMATION STANDBY HARNESS \|[^\]\n]*\| role=([A-Za-z0-9_-]+)[ |\]]")


def _wgpt_applied_render(text):
    """The render arguments the text in config.json was applied with: (role, {dot, project, ops_base}) from its
    header and Context line, or None when it is not a dotomation render."""
    m = _HARNESS_HEADER_RE.match(text)
    if not m:
        return None
    ctx = {}
    for line in text.splitlines():
        if line.startswith("Context: "):
            for part in line[len("Context: "):].split(" | "):
                key, sep, val = part.partition("=")
                if sep:
                    ctx[key.strip()] = val.strip()
    return m.group(1), {"dot": ctx.get("Dot"), "project": ctx.get("Project"), "ops_base": ctx.get("OpsBase")}


def _wgpt_reapply_instructions(cfg, ledger, pilot_dir, data_dir, dot, cooldown_min, current=None):
    """Put the standing instructions back into the daemon's config.json when the pinned dots.py now renders them
    differently: the daemon's own settings save writes old text back, and a dotomation update changes the rules
    or pin, and in both cases the daemon serves exactly what the file holds. A dotomation render is re-rendered
    with the role, Dot, Project and OpsBase it was applied with (left alone when that Dot is another dot's); an
    empty file gets this pilot's own render; other text is the owner's and is never overwritten unattended, a
    person is told once per owner text which apply puts the rendered text there and how to turn this off. Written through the `apply` path (backup,
    other keys untouched), at most once per expected sha per cooldown; the restart that loads it is
    _wgpt_sync_instructions'."""
    cfg_path = os.path.join(data_dir, "config.json")
    try:
        if os.path.islink(cfg_path):
            raise OSError(f"{cfg_path} is a symlink")
        doc = _wgpt_read_config(cfg_path)
    except (OSError, ValueError, RecursionError) as exc:
        doc, read_err = None, exc
    current_text = str(((doc or {}).get("mcp") or {}).get("instructions") or "")
    applied = _wgpt_applied_render(current_text.strip())
    if doc is not None and current_text.strip() and applied is None:
        # told once per owner text: the record goes when the file holds something else, so a later return of
        # owner text, or a changed one, is told again
        owner_sha = hashlib.sha256(current_text.encode("utf-8")).hexdigest()[:16]
        told = ledger.get("instructions_owner") if isinstance(ledger.get("instructions_owner"), dict) else {}
        print(f"PILOT_INSTRUCTIONS dot={dot} sha={owner_sha} state=owner_text", flush=True)
        if told.get("sha") == owner_sha:
            return
        ok_n, detail = _send_notification(
            cfg, f"INSTRUCTIONS_OWNER_TEXT {dot}",
            f"{cfg_path} holds standing instructions dotomation did not render, so they stay; to use dotomation's, "
            "run: " + shlex.join(["python3", os.path.abspath(__file__), "--pilot-dir", pilot_dir, "wgpt-instructions",
                                  "apply", "--config", cfg_path])
            + f"; to keep yours, set daemon_health.reapply_instructions to false in {os.path.join(pilot_dir, 'config.json')}")
        if ok_n:
            ledger["instructions_owner"] = {"sha": owner_sha, "t": _now_iso()}
        else:
            print(f"PILOT_NOTIFY_ERROR instructions_owner:{dot} {_clean_oneline(detail)}", flush=True)
        return
    if doc is not None:
        ledger.pop("instructions_owner", None)
    role, ctx = applied if applied else ("worker", {"dot": dot, "project": cfg.get("project"),
                                                    "ops_base": cfg.get("ops_base")})
    if ctx["dot"] and ctx["dot"] != dot:
        return  # another dot's text: doctor reports it, and it is not this pilot's to change
    try:
        expected, sha = _build_wgpt_instructions(dot=ctx["dot"], project=ctx["project"], ops_base=ctx["ops_base"],
                                                 role=role, dots_py=cfg.get("dots_py"),
                                                 expected_sha256=cfg.get("dots_sha256"), require_pinned=True)
    except ValueError as exc:
        print(f"PILOT_INSTRUCTIONS dot={dot} state=render_failed detail={_clean_oneline(_redact_text(str(exc)))}", flush=True)
        return
    try:
        if doc is None:
            raise read_err
        if current_text == expected:
            return
        rec = ledger.get("instructions_applied") if isinstance(ledger.get("instructions_applied"), dict) else {}
        if rec.get("sha") == sha and _cooldown_active(rec, "t", cooldown_min, current=current):
            print(f"PILOT_INSTRUCTIONS dot={dot} sha={sha} state=stale_again_within_cooldown", flush=True)
            return
        backup = _atomic_replace_owned_file(cfg_path, _wgpt_instructions_payload(doc, expected),
                                            preserve_mode=True, create_backup=True)
    except (OSError, ValueError, RecursionError) as exc:
        print(f"PILOT_INSTRUCTIONS dot={dot} sha={sha} state=stale_unwritable", flush=True)
        _notify_once(cfg, ledger, f"instructions_stale:{dot}:{sha}", f"INSTRUCTIONS_STALE {dot}",
                     f"{cfg_path} does not hold the standing instructions this pilot renders ({sha}) and cannot be "
                     f"rewritten ({_clean_oneline(str(exc))[:160]}); make it a readable, writable JSON file owned by "
                     "this user, and the next tick applies them", cooldown_min, current)
        return
    ledger["instructions_applied"] = {"sha": sha, "t": _now_iso(), "backup": backup}
    print(f"PILOT_INSTRUCTIONS dot={dot} sha={sha} state=applied backup={backup}", flush=True)


def cmd_wgpt_instructions(args):
    _, cfg = _load_pilot_cfg_optional(args)
    dot = getattr(args, "dot", None) or cfg.get("dot")
    project = getattr(args, "project", None) or cfg.get("project")
    ops_base = getattr(args, "ops_base", None) or cfg.get("ops_base")
    if dot:
        dot = _validate_token("dot", dot)
    if project:
        project = _validate_token("project", project)
    role = getattr(args, "role", None) or "worker"
    dots_py = getattr(args, "dots_py", None) or cfg.get("dots_py")
    expected_sha = cfg.get("dots_sha256") if not getattr(args, "dots_py", None) else None
    text, sha = _build_wgpt_instructions(
        dot=dot, project=project, ops_base=ops_base, role=role, dots_py=dots_py, expected_sha256=expected_sha
    )
    action = args.wgpt_cmd

    if action == "render":
        if args.json:
            print(json.dumps({
                "v": 1, "sha256": sha, "chars": len(text), "max_chars": WGPT_MAX_INSTRUCTIONS_CHARS, "text": text,
            }, ensure_ascii=False, indent=1))
        else:
            print(text, flush=True)
        return 0

    cfg_path = _check_safe_filesystem_path(args.config, "--config")
    try:
        doc = _wgpt_read_config(cfg_path)
    except (OSError, ValueError, RecursionError) as exc:
        _die(f"cannot read wgpt config {cfg_path}: {exc}")
    mcp_obj = doc.get("mcp")

    if action == "check":
        current_txt = str((mcp_obj or {}).get("instructions") or "")
        current_sha = hashlib.sha256(current_txt.encode("utf-8")).hexdigest()[:16] if current_txt else ""
        matched = current_txt == text and len(current_txt) <= 4000
        res = {
            "ok": matched,
            "config": cfg_path,
            "chars": len(current_txt),
            "daemon_limit": 4000,
            "current_sha256": current_sha,
            "expected_sha256": sha,
        }
        if args.json:
            print(json.dumps(res, ensure_ascii=False, indent=1))
        else:
            print(
                f"WGPT_INSTRUCTIONS_CHECK ok={str(matched).lower()} chars={len(current_txt)}/4000 "
                f"current={current_sha or 'empty'} expected={sha}",
                flush=True,
            )
        return 0 if matched else 2

    # action == "apply"
    payload = _wgpt_instructions_payload(doc, text)
    # A running Web GPT Agent daemon (observed in web-gpt-agent 2.3.0) reads config.json only at startup and
    # rewrites the whole file from memory on its own settings saves. The new instructions reach no session,
    # old or new, until the daemon restarts, and a settings save before then writes the old value back.
    takes_effect = "after_daemon_restart"
    restart_note = (
        "the running daemon keeps serving its old instructions to every session until it restarts and may "
        "write them back on its next settings save; run `check` again right before restarting the daemon"
    )
    if getattr(args, "dry_run", False):
        out = {
            "ok": True,
            "dry_run": True,
            "config": cfg_path,
            "sha256": sha,
            "chars": len(text),
            "daemon_limit": 4000,
            "takes_effect": takes_effect,
            "note": restart_note,
        }
        if args.json:
            print(json.dumps(out, ensure_ascii=False, indent=1))
        else:
            print(
                f"WGPT_INSTRUCTIONS_DRY_RUN config={cfg_path} sha256={sha} chars={len(text)}/4000 "
                f"takes_effect={takes_effect}",
                flush=True,
            )
        return 0

    try:
        backup_path = _atomic_replace_owned_file(cfg_path, payload, preserve_mode=True, create_backup=True)
    except (OSError, ValueError) as exc:
        _die(f"failed updating wgpt config {cfg_path}: {exc}")
    out = {
        "ok": True,
        "dry_run": False,
        "config": cfg_path,
        "backup": backup_path,
        "sha256": sha,
        "chars": len(text),
        "daemon_limit": 4000,
        "takes_effect": takes_effect,
        "note": restart_note,
    }
    if args.json:
        print(json.dumps(out, ensure_ascii=False, indent=1))
    else:
        print(
            f"WGPT_INSTRUCTIONS_APPLIED config={cfg_path} sha256={sha} chars={len(text)}/4000 "
            f"takes_effect={takes_effect} backup={backup_path}",
            flush=True,
        )
        print(f"  note: {restart_note}", flush=True)
    return 0


def _resolve_recovery_args(args):
    _, cfg = _load_pilot_cfg_optional(args)
    rec = cfg.get("recovery") if isinstance(cfg.get("recovery"), dict) else {}
    dot = _validate_token("dot", getattr(args, "dot", None) or cfg.get("dot") or _die("--dot or pilot config.dot required"))
    ops_base = os.path.abspath(os.path.expanduser(getattr(args, "ops_base", None) or cfg.get("ops_base") or DEFAULT_OPS_BASE))
    script_raw = getattr(args, "recovery_script", None) or rec.get("script")
    sha_raw = getattr(args, "recovery_sha256", None) or rec.get("sha256")
    ledger_raw = getattr(args, "ledger_dir", None) or rec.get("ledger_dir")
    anchor_raw = getattr(args, "anchor_dir", None) or rec.get("anchor_dir")
    sha = str(sha_raw or "").strip().lower()
    if not script_raw or not HEX64_RE.fullmatch(sha):
        _die("recovery script and 64-hex sha256 required (via flags or pilot config)")
    script_abs = _check_safe_filesystem_path(script_raw, "--recovery-script")
    if not ledger_raw:
        _die("--ledger-dir (or pilot recovery.ledger_dir) required")
    ledger_abs = _check_safe_filesystem_path(ledger_raw, "--ledger-dir")
    if not os.path.isdir(ledger_abs):
        _die(f"recovery ledger directory not found: {ledger_abs}")
    anchor_abs = None
    if anchor_raw:
        anchor_cand = _resolve_safe_pilot_path(anchor_raw, label="recovery anchor dir")
        real_ops = os.path.realpath(ops_base)
        real_anc = os.path.realpath(anchor_cand)
        try:
            if os.path.commonpath([real_ops, real_anc]) == real_ops:
                _die(f"anchor_dir must stay outside ops_base ({real_ops})")
        except ValueError:
            pass
        anchor_abs = anchor_cand
    try:
        mod = _load_pinned_module("dots_recovery", script_abs, expected_sha256=sha)
    except Exception as exc:
        _die(str(exc))
    if not callable(getattr(mod, "identity", None)) or not callable(getattr(mod, "inspect", None)):
        _die(f"{script_abs} must define identity(root) and inspect(root)")
    return dot, ops_base, script_abs, sha, ledger_abs, anchor_abs, mod


def _normalize_recovery_jobs(raw_jobs):
    if not isinstance(raw_jobs, dict) or not all(isinstance(v, dict) and isinstance(v.get("phase"), str) for v in raw_jobs.values()):
        _die("unexpected recovery.py inspect() ledger shape")
    out = {}
    for jid, row in sorted(raw_jobs.items()):
        out[str(jid)] = {
            "phase": row.get("phase"),
            "rev": row.get("rev") if row.get("rev") is not None else row.get("revision"),
            "head": row.get("head") or row.get("sha256") or row.get("checkpoint"),
            "stage": row.get("stage"),
            "next_stage": row.get("next_stage"),
            "environment": row.get("environment"),
            "generation": row.get("generation"),
            "attempt": row.get("attempt"),
            "recoveries": row.get("recoveries"),
        }
    return out


def _validate_recovery_scalar(label, raw_val, allow_none=False):
    if raw_val is None and allow_none:
        return None
    if isinstance(raw_val, bool) or raw_val is None or not isinstance(raw_val, (int, str)):
        _die(f"invalid {label} in recovery ledger: expected integer or safe token")
    txt = str(raw_val)
    if not TOKEN_RE.fullmatch(txt):
        _die(f"unsafe {label} in recovery ledger: {txt!r}")
    return txt


def _validate_store_uuid(raw_uuid):
    if not isinstance(raw_uuid, str) or not raw_uuid.strip() or any(c in raw_uuid for c in ("\n", "\r", "\x00")):
        _die("invalid store_uuid returned by recovery identity()")
    cleaned = _clean_oneline(_redact_text(raw_uuid))
    if not cleaned:
        _die("invalid store_uuid returned by recovery identity()")
    return cleaned


def cmd_vm_backup(args):
    dot, ops_base, script_abs, sha, ledger_abs, anchor_abs, mod = _resolve_recovery_args(args)
    lpath = pathlib.Path(ledger_abs)
    action = args.vm_cmd

    if action == "status":
        try:
            store_uuid = _validate_store_uuid(mod.identity(lpath))
            jobs = _normalize_recovery_jobs(mod.inspect(lpath))
        except SystemExit:
            raise
        except Exception as exc:
            _die(f"recovery inspect failed: {exc}")
        anchor_doc = None
        if anchor_abs:
            dot_sub_raw = os.path.join(anchor_abs, dot)
            if os.path.islink(dot_sub_raw):
                _die(f"recovery dot anchor dir must not be a symlink: {dot_sub_raw}")
            if os.path.isdir(dot_sub_raw) and os.path.lexists(os.path.join(dot_sub_raw, "anchor.json")):
                dot_dir = _ensure_private_dir(dot_sub_raw, label="recovery dot anchor dir")
                anchor_doc = _load_private_json_safe(os.path.join(dot_dir, "anchor.json"), dot_dir, default=None)
        if not anchor_abs:
            parity = "ANCHOR_UNCONFIGURED"
        elif not isinstance(anchor_doc, dict):
            parity = "EMPTY_VERIFIED" if not jobs else "ANCHOR_MISSING"
        elif anchor_doc.get("store_uuid") == store_uuid and anchor_doc.get("jobs") == jobs:
            parity = "EMPTY_VERIFIED" if not jobs else "MATCH"
        else:
            parity = "DRIFT"
        res = {
            "v": 1,
            "dot": dot,
            "store_uuid": store_uuid,
            "recovery_script": script_abs,
            "recovery_sha256": sha,
            "ledger_dir": ledger_abs,
            "anchor_dir": anchor_abs,
            "parity": parity,
            "job_count": len(jobs),
            "jobs": jobs,
        }
        if args.json:
            print(json.dumps(_redact_tree(res), ensure_ascii=False, indent=1))
        else:
            print(f"VM_BACKUP_STATUS dot={dot} store_uuid={_clean_oneline(_redact_text(store_uuid))} jobs={len(jobs)} parity={parity}", flush=True)
            for jid, jrow in sorted(jobs.items()):
                jid_s = _clean_oneline(_redact_text(jid)) or "-"
                phase_s = _clean_oneline(_redact_text(jrow.get("phase"))) or "-"
                rev_s = _clean_oneline(_redact_text(jrow.get("rev"))) or "-"
                next_s = _clean_oneline(_redact_text(jrow.get("next_stage"))) or "-"
                head_s = (_clean_oneline(_redact_text(jrow.get("head") or "")) or "")[:16]
                print(
                    f"  job={jid_s} phase={phase_s} rev={rev_s} next={next_s} head={head_s}",
                    flush=True,
                )
        return 0

    if action == "sync-anchor":
        if not anchor_abs:
            _die("--anchor-dir (or pilot recovery.anchor_dir) is required for sync-anchor")
        try:
            id1 = _validate_store_uuid(mod.identity(lpath))
            jobs1 = _normalize_recovery_jobs(mod.inspect(lpath))
            id2 = _validate_store_uuid(mod.identity(lpath))
            jobs2 = _normalize_recovery_jobs(mod.inspect(lpath))
        except SystemExit:
            raise
        except Exception as exc:
            _die(f"recovery inspect failed: {exc}")
        if id1 != id2 or jobs1 != jobs2:
            _die("ledger mutated during single-writer read window; retry when idle", code=2)
        safe_jobs = {}
        for jid, jrow in sorted(jobs1.items()):
            safe_jid = _validate_token("job", jid)
            safe_jobs[safe_jid] = jrow
        base_anchor = _ensure_independent_anchor_dir(anchor_abs, ops_base)
        dot_dir = _ensure_private_dir(os.path.join(base_anchor, dot), label="recovery dot anchor dir")
        anchor_doc = {
            "schema": 1,
            "dot": dot,
            "store_uuid": id1,
            "recovery_sha256": sha,
            "verified_utc": _now_iso(),
            "jobs": safe_jobs,
        }
        anchor_text = json.dumps(anchor_doc, ensure_ascii=False, indent=1, sort_keys=True) + "\n"
        anchor_path = os.path.join(dot_dir, "anchor.json")
        _write_private_atomic(anchor_path, anchor_text, dot_dir)
        readback_bytes = _read_private_bytes(anchor_path, dot_dir, require_strict_mode=True)
        expected_sha = hashlib.sha256(anchor_text.encode("utf-8")).hexdigest()
        actual_sha = hashlib.sha256(readback_bytes).hexdigest()
        if actual_sha != expected_sha:
            _die("anchor readback hash mismatch")
        job_files = []
        for safe_jid, jrow in sorted(safe_jobs.items()):
            jdoc = {
                "schema": 1,
                "dot": dot,
                "store_uuid": id1,
                "job": safe_jid,
                "verified_utc": anchor_doc["verified_utc"],
                **jrow,
            }
            jpath = os.path.join(dot_dir, f"job-{safe_jid}.json")
            _write_private_atomic(jpath, json.dumps(jdoc, ensure_ascii=False, indent=1, sort_keys=True) + "\n", dot_dir)
            job_files.append(jpath)
        res = {
            "ok": True,
            "dot": dot,
            "store_uuid": id1,
            "anchor_path": anchor_path,
            "anchor_sha256": actual_sha,
            "job_count": len(safe_jobs),
            "job_files": job_files,
        }
        if args.json:
            print(json.dumps(_redact_tree(res), ensure_ascii=False, indent=1))
        else:
            print(
                f"VM_ANCHOR_SYNCED dot={dot} store_uuid={_clean_oneline(_redact_text(id1))} jobs={len(safe_jobs)} "
                f"anchor={anchor_path} sha256={actual_sha[:16]}",
                flush=True,
            )
        return 0

    # action == "restore-cmd"
    job_id = _validate_token("job", args.job)
    try:
        store_uuid = _validate_store_uuid(mod.identity(lpath))
        jobs = _normalize_recovery_jobs(mod.inspect(lpath))
    except SystemExit:
        raise
    except Exception as exc:
        _die(f"recovery inspect failed: {exc}")
    if job_id not in jobs:
        _die(f"job {job_id!r} not found in recovery ledger {ledger_abs}")
    j = jobs[job_id]
    rev_arg = _validate_recovery_scalar("rev", j.get("rev"))
    att_arg = _validate_recovery_scalar("attempt", j.get("attempt"), allow_none=True) or "0"
    raw_head = str(j.get("head") or "")
    if any(c in raw_head for c in ("\n", "\r", "\x00")):
        _die(f"unsafe head in recovery ledger for job {job_id!r}")
    default_preview = re.sub(r"[^A-Za-z0-9_-]+", "-", f"{job_id}-preview")[:64].strip("-") or "preview"
    explicit_preview = getattr(args, "preview_name", None)
    raw_preview = explicit_preview if explicit_preview is not None else default_preview
    if not isinstance(raw_preview, str) or not re.fullmatch(r"^[A-Za-z0-9_][A-Za-z0-9_-]{0,63}\Z", raw_preview):
        _die(f"--preview-name must match ^[A-Za-z0-9_][A-Za-z0-9_-]{{0,63}}$ (got {raw_preview!r})")
    dest_name = raw_preview
    cmds = [
        f"sha256sum {shlex.quote(script_abs)}  # must equal {sha}",
        f"python3 -B {shlex.quote(script_abs)} identity  # must equal {store_uuid}",
        f"python3 -B {shlex.quote(script_abs)} status",
        f"python3 -B {shlex.quote(script_abs)} anchor {shlex.quote(job_id)} {shlex.quote(rev_arg)} {shlex.quote(raw_head)}",
        f"python3 -B {shlex.quote(script_abs)} preview {shlex.quote(job_id)} {shlex.quote(rev_arg)} {shlex.quote(att_arg)} {shlex.quote(dest_name)}",
    ]
    res = {
        "v": 1,
        "dot": dot,
        "store_uuid": store_uuid,
        "job": job_id,
        "state": j,
        "commands": cmds,
    }
    if args.json:
        print(json.dumps(_redact_tree(res), ensure_ascii=False, indent=1))
    else:
        phase_s = _clean_oneline(_redact_text(j.get("phase"))) or "-"
        next_s = _clean_oneline(_redact_text(j.get("next_stage"))) or "-"
        print(f"VM_RESTORE_PLAN dot={dot} job={job_id} phase={phase_s} next_stage={next_s}", flush=True)
        for c in cmds:
            print(_clean_oneline(_redact_text(c)), flush=True)
    return 0


def build_parser():
    p = argparse.ArgumentParser(
        prog="dots_pilot.py",
        description="Zero-AI-token, Python 3.9+ stdlib-only single-repo bootstrap & pilot for dotomation",
    )
    p.add_argument("--pilot-dir", default=DEFAULT_PILOT_DIR, help="owner-private state directory (default ~/.dotomation-pilot)")
    sub = p.add_subparsers(dest="cmd", required=True)

    pi = sub.add_parser("init", help="initialize private pilot dir, config, ops_base, and loop track contracts")
    pi.add_argument("--dot", default=None)
    pi.add_argument("--project", default=None)
    pi.add_argument("--ops-base", dest="ops_base", default=None)
    pi.add_argument("--preset", choices=sorted(PRESETS), default=None)
    pi.add_argument("--config", help="optional JSON template matching dots-pilot.example.json")
    pi.add_argument("--dots-py", dest="dots_py")
    pi.add_argument("--dots-monitor-py", dest="dots_monitor_py")
    pi.add_argument("--monitor-config", dest="monitor_config")
    pi.add_argument("--chat-transport", dest="chat_transport", choices=("stdout", "command", "aside"))
    pi.add_argument("--target-url", dest="target_url")
    pi.add_argument("--cdp-url", dest="cdp_url")
    pi.add_argument("--chat-cmd", dest="chat_cmd")
    pi.add_argument("--notify-mode", dest="notify_mode", choices=("stdout", "command", "webhook"))
    pi.add_argument("--webhook-url-env", dest="webhook_url_env")
    pi.add_argument("--notify-cmd", dest="notify_cmd")
    pi.add_argument("--daemon-heal", dest="daemon_heal", action="store_true")
    pi.add_argument("--unit-label", dest="unit_label")
    pi.add_argument("--interval", type=int)
    pi.add_argument("--cooldown-min", dest="cooldown_min", type=int)
    pi.add_argument("--idle-max-age-min", dest="idle_max_age_min", type=int)
    pi.add_argument("--recovery-script", dest="recovery_script")
    pi.add_argument("--recovery-sha256", dest="recovery_sha256")
    pi.add_argument("--recovery-ledger", dest="recovery_ledger")
    pi.add_argument("--recovery-anchor-dir", dest="recovery_anchor_dir")
    pi.add_argument("--require-astra-ack", dest="require_astra_ack", action="store_true")
    pi.add_argument("--no-apply-tracks", dest="no_apply_tracks", action="store_true")
    pi.add_argument("--force", action="store_true")

    pa = sub.add_parser("apply-tracks", help="apply configured preset/tracks into ops_base via dots.py loop init")
    pa.add_argument("--force", action="store_true")

    po = sub.add_parser("once", help="run one nonce-authenticated watch + monitor + heal/wake tick")
    po.add_argument("--verbose", action="store_true")

    pr = sub.add_parser("run", help="foreground loop running once every --interval seconds")
    pr.add_argument("--interval", type=int)
    pr.add_argument("--max-ticks", dest="max_ticks", type=int, default=0)

    ps = sub.add_parser("sentinel", help="internal nonce-authenticated hook called by dots.py watch")
    ps.add_argument("--nonce", required=False, default=None)
    ps.add_argument("--kind", required=True, choices=("wake", "fill", "idle", "notify"))
    ps.add_argument("--dot", default="none")
    ps.add_argument("--agent", default="none")
    ps.add_argument("--project", default="none")
    ps.add_argument("--id", default="none")
    ps.add_argument("--why", default="")
    ps.add_argument("--lanes", default="")
    ps.add_argument("--track", default="none")
    ps.add_argument("--task", default="")
    ps.add_argument("--age", default="-")

    psay = sub.add_parser("say", help="send one manual message via configured chat transport")
    psay.add_argument("--text")

    pst = sub.add_parser("status", help="show pilot pin, heartbeat, and loop track states")
    pst.add_argument("--json", action="store_true")

    pbr = sub.add_parser("brief", help="print role-bound Astra v2 Mode 1 subagent briefs for configured tracks")
    pbr.add_argument("--track")
    pbr.add_argument("--json", action="store_true")

    pdoc = sub.add_parser("doctor", help="validate environment, private permissions, pins, and transports")
    pdoc.add_argument("--json", action="store_true")

    prs = sub.add_parser("render-service", help="print launchd or systemd user template (does not install)")
    prs.add_argument("--target", required=True, choices=("launchd", "systemd"))
    prs.add_argument("--interval", type=int)

    pwg = sub.add_parser("wgpt-instructions", help="render, check, or safely apply standing mcp.instructions in wgpt-daemon config.json")
    pwg_sub = pwg.add_subparsers(dest="wgpt_cmd", required=True)
    for wact in ("render", "check", "apply"):
        wact_help = {
            "render": "print the standing Web GPT Agent mcp.instructions",
            "check": "compare config.json mcp.instructions with the rendered text",
            "apply": "write mcp.instructions into config.json; a running daemon serves them only after it restarts",
        }[wact]
        wsp = pwg_sub.add_parser(wact, help=wact_help)
        wsp.add_argument("--dot")
        wsp.add_argument("--project")
        wsp.add_argument("--ops-base", dest="ops_base")
        wsp.add_argument("--role", default="worker")
        wsp.add_argument("--dots-py", dest="dots_py")
        if wact in ("check", "apply"):
            wsp.add_argument("--config", required=True, help="path to wgpt-daemon data/config.json")
        if wact == "apply":
            wsp.add_argument("--dry-run", action="store_true")
        wsp.add_argument("--json", action="store_true")

    pvm = sub.add_parser("vm-backup", help="inspect pinned recovery ledger, sync external backup anchor, and print safe restore steps")
    pvm_sub = pvm.add_subparsers(dest="vm_cmd", required=True)
    for vact in ("status", "sync-anchor", "restore-cmd"):
        vsp = pvm_sub.add_parser(vact, help=f"{vact} for VM watchdog recovery ledger & external anchor")
        vsp.add_argument("--dot")
        vsp.add_argument("--ops-base", dest="ops_base")
        vsp.add_argument("--recovery-script", dest="recovery_script")
        vsp.add_argument("--recovery-sha256", dest="recovery_sha256")
        vsp.add_argument("--ledger-dir", dest="ledger_dir")
        vsp.add_argument("--anchor-dir", dest="anchor_dir")
        if vact == "restore-cmd":
            vsp.add_argument("--job", required=True)
            vsp.add_argument("--preview-name", dest="preview_name")
        vsp.add_argument("--json", action="store_true")

    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    dispatch = {
        "init": cmd_init,
        "apply-tracks": cmd_apply_tracks,
        "once": cmd_once,
        "run": cmd_run,
        "sentinel": cmd_sentinel,
        "say": cmd_say,
        "status": cmd_status,
        "brief": cmd_brief,
        "doctor": cmd_doctor,
        "render-service": cmd_render_service,
        "wgpt-instructions": cmd_wgpt_instructions,
        "vm-backup": cmd_vm_backup,
    }
    return dispatch[args.cmd](args)


if __name__ == "__main__":
    sys.exit(main())
