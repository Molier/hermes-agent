"""auto-resume plugin — continue a session by itself when its usage limit resets.

``/autoresume on`` saves the calling session and ``/autoresume all`` covers every chat of the profile.
When a turn of such a session stops on a usage limit, ``on_session_end`` schedules a one-shot cron job for the reset time; the job (``resume_session.py``)
reopens the session and tells the agent to continue.
"""

from __future__ import annotations

import json
import logging
import re
import shutil
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any

from agent import account_usage
from agent.runtime_cwd import resolve_agent_cwd
from gateway.session_context import get_session_env
from hermes_constants import get_hermes_home
from utils import atomic_json_write, read_json_or_empty

logger = logging.getLogger(__name__)

_ON = "Auto-resume is ON. If a usage limit is hit, I will schedule a one-time task to resume when it resets."
_OFF = "Auto-resume is OFF."
_ALL_ON = "Auto-resume is ON for every chat in this profile. Use /autoresume off in a chat to leave it out."
_ALL_OFF = "Auto-resume for every chat is OFF. Chats you turned on yourself stay on."
_RESET_MARGIN_SECONDS = 10
_UNKNOWN_RESET_SECONDS = 300
_MAX_GUESSES = 2  # the five-minute guess and one re-check
_MAX_RESUMES = 5  # in a row, without the session finishing a turn
_SPACING_SECONDS = 60  # sessions share the account, so they must not all restart in the same minute
# "All chats" means chats: delegate_task children have delegation.auto_resume, cron jobs run again on
# their own schedule, and the caller of a one-shot or tool run already got its failure.
_NOT_CHATS = frozenset({"subagent", "cron", "oneshot", "tool"})
# Hermes reports a plan limit without a reset time as "billing", and a routed provider's 429 as
# "upstream_rate_limit". An account that is out of credit also lands here: two guesses, then it stops.
_LIMIT_CLASSES = frozenset({"rate_limit", "upstream_rate_limit", "billing"})

_LOG_TAIL_BYTES = 256 * 1024
_LOG_MAX_AGE_SECONDS = 600
_RESETS_IN = re.compile(r"(?:resets_in_seconds|retry[-_ ]after)\W{1,4}(\d+(?:\.\d+)?)", re.IGNORECASE)
_RESETS_AT = re.compile(
    r"resets?_at\W{1,4}(\d{4}-\d\d-\d\dT[\d:.]+(?:Z|[+-]\d\d:?\d\d)?|\d{10}(?:\.\d+)?)", re.IGNORECASE)


def _state_path() -> Path:
    return get_hermes_home() / "auto-resume-state.json"


def _read_state() -> dict[str, Any]:
    """``sessions`` maps a session id to its entry (``_entry``). ``waiting`` holds entries by session
    key for chats turned on before their first message, which have no session id yet."""
    return {"all_sessions": False, "sessions": {}, "waiting": {}, **read_json_or_empty(_state_path())}


def _save_state(state: dict[str, Any]) -> None:
    atomic_json_write(_state_path(), state)


def _entry(workdir: str, deliver: str, *, automatic: bool = False) -> dict[str, Any]:
    """``resume_at`` is when the current job may run; the job's script does nothing without it, so a
    job that is already due when its resume becomes obsolete stays harmless. ``automatic`` entries come
    from ``/autoresume all`` and are dropped once their session finishes a turn."""
    return {"enabled": True, "automatic": automatic, "workdir": workdir, "deliver": deliver,
            "guesses": 0, "resumes": 0, "resume_at": None}


def _job_name(session_id: str) -> str:
    return f"auto-resume-{session_id}"


def _script_path(session_id: str) -> Path:
    """One copy per session: cron passes a script no arguments, so its file name says which session."""
    return get_hermes_home() / "scripts" / f"auto_resume_{session_id}.py"


def _delivery_target(platform: str, source: Any) -> str:
    """The chat that gets the resumed answer. A local session shows it in its own history instead."""
    if source is None or platform == "local":
        return "local"
    return ":".join(str(part) for part in (platform, source.chat_id, source.thread_id) if part)


def _calling_chat(platform: str) -> str:
    """``_delivery_target`` of the running turn's own chat, for a session nobody ran the command in."""
    chat = [get_session_env(f"HERMES_SESSION_{name}") for name in ("PLATFORM", "CHAT_ID", "THREAD_ID")]
    if not chat[1] or chat[0] in ("", "local", "cli", "tui", "desktop"):
        return "local"
    return ":".join(part for part in chat if part)


def _reset_from_usage(provider: str | None) -> float | None:
    """When the provider's used-up plan windows have all reopened, from its usage endpoint."""
    snapshot = account_usage.fetch_account_usage(provider, read_only=True) if provider else None
    full = [(w.scope, w.reset_at.timestamp()) for w in (snapshot.windows if snapshot else ())
            if w.reset_at and (w.used_percent or 0) >= 100]
    # A full single-model window may belong to another model, so it counts only on its own.
    account = [reset for scope, reset in full if scope == "account"]
    return max(account or [reset for _, reset in full], default=None)


def _reset_in_line(line: str, logged_at: float) -> float | None:
    if match := _RESETS_AT.search(line):
        value = match[1]
        return datetime.fromisoformat(value).timestamp() if "T" in value.upper() else float(value)
    match = _RESETS_IN.search(line)
    return logged_at + float(match[1]) if match else None


def _reset_from_log(session_id: str) -> float | None:
    """The newest reset time ``agent.log`` recorded for this session in the last ten minutes."""
    try:
        with (get_hermes_home() / "logs" / "agent.log").open("rb") as log:
            log.seek(max(0, log.seek(0, 2) - _LOG_TAIL_BYTES))
            lines = log.read().decode("utf-8", "replace").splitlines()
    except OSError:
        return None
    for line in reversed(lines):
        if session_id not in line:
            continue
        try:
            logged_at = datetime.fromisoformat(line[:19]).timestamp()
            if logged_at < time.time() - _LOG_MAX_AGE_SECONDS:
                return None
            reset = _reset_in_line(line, logged_at)
        except ValueError:
            continue
        if reset is not None:
            return reset
    return None


class AutoResume:
    def __init__(self, ctx: Any) -> None:
        self._ctx = ctx
        self._lock = threading.Lock()
        self._failed_provider: dict[str, str] = {}  # session id -> provider of its last failed request

    def _cron(self, action: str, **args: Any) -> dict[str, Any]:
        result = json.loads(self._ctx.dispatch_tool("cronjob_manage", {"action": action, **args}))
        if not result.get("success"):
            raise RuntimeError(f"cron {action} failed: {result.get('error')}")
        return result

    def _pending_job(self, session_id: str) -> dict[str, Any] | None:
        """The session's job that has not started. A running one is left out: removing it kills the run."""
        for job in self._cron("list")["jobs"]:
            if (job["name"] == _job_name(session_id) and job["next_run_at"]
                    and datetime.fromisoformat(job["next_run_at"]).timestamp() > time.time()):
                return job
        return None

    def _cancel(self, session_id: str, entry: dict[str, Any]) -> None:
        if entry["resume_at"] is None:
            return
        entry["resume_at"] = None
        if job := self._pending_job(session_id):
            self._cron("remove", job_id=job["job_id"])
            _script_path(session_id).unlink(missing_ok=True)

    def command(self, raw_args: str, *, session_id: str = "", session_key: str = "", platform: str = "",
                source: Any = None) -> str:
        action = " ".join(raw_args.lower().split())
        with self._lock:
            state = _read_state()
            if action in ("all", "all on"):
                state["all_sessions"] = True
                _save_state(state)
                return _ALL_ON
            if action == "all off":
                state["all_sessions"] = False
                for automatic in [sid for sid, entry in state["sessions"].items() if entry["automatic"]]:
                    self._cancel(automatic, state["sessions"].pop(automatic))
                _save_state(state)
                return _ALL_OFF
            if action == "on":
                entry = _entry(str(resolve_agent_cwd()), _delivery_target(platform, source))
                if session_id:
                    entry["resume_at"] = state["sessions"].get(session_id, entry)["resume_at"]
                    state["sessions"][session_id] = entry
                else:
                    state["waiting"][session_key] = entry
                _save_state(state)
                return _ON
            if action == "off":
                state["waiting"].pop(session_key, None)
                if entry := state["sessions"].pop(session_id, None):
                    self._cancel(session_id, entry)
                if state["all_sessions"] and session_id:  # remembered, or "all" would pick it up again
                    state["sessions"][session_id] = {**_entry("", "local"), "enabled": False}
                _save_state(state)
                return _OFF
            if action:
                return "Usage: /autoresume [on|off|all|all off]"
            entry = state["sessions"].get(session_id) or state["waiting"].get(session_key)
            if not (entry["enabled"] if entry else state["all_sessions"]):
                return _OFF
            job = self._pending_job(session_id) if entry and entry["resume_at"] else None
        scope = " for every chat" if state["all_sessions"] else ""
        if job is None:
            return f"Auto-resume is ON{scope}. No resume is scheduled."
        run_at = datetime.fromisoformat(job["next_run_at"]).astimezone()
        return f"Auto-resume is ON{scope}. Resume scheduled for {run_at:%Y-%m-%d %H:%M}."

    def on_api_request_error(self, *, session_id: str, provider: str, **_: Any) -> None:
        self._failed_provider[session_id] = provider

    def _is_chat(self, platform: str) -> bool:
        return not (platform in _NOT_CHATS or self._ctx.session_source() in _NOT_CHATS
                    or self._ctx.in_delegated_child() or self._ctx.fork_origin())

    def _entry_for(self, state: dict[str, Any], session_id: str, platform: str) -> dict[str, Any] | None:
        """The ended turn's entry, added to *state* when its chat was turned on before it had a session
        or is covered by "all"."""
        entry = state["sessions"].get(session_id)
        if entry is None and state["waiting"]:
            entry = state["waiting"].pop(get_session_env("HERMES_SESSION_KEY"), None)
        if entry is None and state["all_sessions"] and self._is_chat(platform):
            entry = _entry("", _calling_chat(platform), automatic=True)
        if entry is not None:
            state["sessions"][session_id] = entry
        return entry

    def on_session_end(self, *, session_id: str, platform: str = "", completed: bool = False,
                       failure_class: str | None = None, failure_resets_at: float | None = None,
                       **_: Any) -> None:
        provider = self._failed_provider.pop(session_id, None)
        limited = failure_class in _LIMIT_CLASSES
        if not (completed or limited):
            return
        with self._lock:
            state = _read_state()
            before = json.dumps(state)
            entry = self._entry_for(state, session_id, platform)
            if entry is None or not entry["enabled"]:
                return
            if completed:
                self._cancel(session_id, entry)
                entry.update(guesses=0, resumes=0)
                if entry["automatic"]:
                    del state["sessions"][session_id]
            else:
                # Hermes binds the session's own folder during a turn, not while a slash command runs.
                entry["workdir"] = self._ctx.session_cwd() or entry["workdir"] or str(resolve_agent_cwd())
                self._schedule(state, session_id, entry,
                               failure_resets_at or _reset_from_usage(provider) or _reset_from_log(session_id))
            if json.dumps(state) != before:
                _save_state(state)

    def _schedule(self, state: dict[str, Any], session_id: str, entry: dict[str, Any],
                  resets_at: float | None) -> None:
        if entry["resume_at"] and self._pending_job(session_id):
            return
        now = time.time()
        known = resets_at is not None and resets_at > now
        if entry["resumes"] >= _MAX_RESUMES or (not known and entry["guesses"] >= _MAX_GUESSES):
            entry["resume_at"] = None
            logger.warning("auto-resume: %s is still limited after %d resumes; giving up",
                           session_id, entry["resumes"])
            return
        if not known:
            entry["guesses"] += 1
        run_at = int(resets_at + _RESET_MARGIN_SECONDS if known else now + _UNKNOWN_RESET_SECONDS)
        taken = [other["resume_at"] for sid, other in state["sessions"].items()
                 if sid != session_id and other["resume_at"]]
        while any(abs(run_at - other) < _SPACING_SECONDS for other in taken):
            run_at += _SPACING_SECONDS
        script = _script_path(session_id)
        script.parent.mkdir(exist_ok=True)
        shutil.copyfile(Path(__file__).with_name("resume_session.py"), script)
        # catch_up: a machine asleep at the reset time resumes when it wakes.
        self._cron("create", name=_job_name(session_id), script=script.name, no_agent=True, repeat=1, catch_up=True,
                   schedule=datetime.fromtimestamp(run_at).astimezone().isoformat(), workdir=entry["workdir"],
                   deliver=entry["deliver"], wrap_response="off")
        entry.update(resume_at=run_at, resumes=entry["resumes"] + 1)
        logger.info("auto-resume: %s resumes at %s", session_id, datetime.fromtimestamp(run_at))


def register(ctx: Any) -> None:
    plugin = AutoResume(ctx)
    ctx.register_command("autoresume", plugin.command, args_hint="[on|off|all|all off]",
                         description="Resume this session, or all of them, when a usage limit resets")
    ctx.register_hook("api_request_error", plugin.on_api_request_error)
    ctx.register_hook("on_session_end", plugin.on_session_end)
