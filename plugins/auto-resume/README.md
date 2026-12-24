# auto-resume

Resumes sessions by themselves when a usage limit resets. Opt-in twice: enable the plugin, then turn it on for one session or for all of them.

```
hermes plugins enable auto-resume
/autoresume on | off          # this session
/autoresume all | all off     # every chat of the profile
```

- `__init__.py`: the `/autoresume` command, and the `on_session_end` hook that schedules a one-shot cron job at the reset time.
- `resume_session.py`: the script that job runs. The plugin copies it to `$HERMES_HOME/scripts/`, one copy per session, the only folder cron runs scripts from.

User guide: `apps/docs/content/en/user-guide/features/built-in-plugins.md`, section auto-resume.
