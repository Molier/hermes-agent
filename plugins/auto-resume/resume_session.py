"""Cron script of the auto-resume plugin: continue the session this file is named after.

The plugin copies it to ``<hermes home>/scripts/auto_resume_<session id>.py``: cron runs scripts from
that folder only, and passes them no arguments.
"""

import subprocess
import sys
import time
from pathlib import Path

from hermes_cli.chat_launch import hermes_command
from hermes_constants import get_hermes_home
from utils import read_json_or_empty

PROMPT = "Usage limit has reset. Continue seamlessly from where you left off, and answer my last message if it went unanswered."


def main() -> int:
    script = Path(__file__)
    session_id = script.stem.removeprefix("auto_resume_")
    entry = read_json_or_empty(get_hermes_home() / "auto-resume-state.json").get("sessions", {}).get(session_id, {})
    resume_at = entry.get("resume_at")
    if not entry.get("enabled") or not resume_at or resume_at > time.time():
        return 0  # turned off, continued by hand, or replaced by a later resume
    script.unlink(missing_ok=True)  # a later limit writes a new copy
    # health: allow HX006 -- cron's own script timeout bounds this run
    return subprocess.run(
        hermes_command(["chat", "--resume", session_id, "--quiet", "--query", PROMPT]), check=False,
    ).returncode


if __name__ == "__main__":
    sys.exit(main())
