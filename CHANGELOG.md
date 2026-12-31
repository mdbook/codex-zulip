# Changelog

## Unreleased

- Messages are delivered again with a `zbus` that prints a time zone after the time; such lines were
  skipped while health said `ok`. Health is now `degraded` when `zbus` prints lines it cannot parse.
- License: GPL-3.0-or-later.
- A group DM is now headed `group DM` and names the other people. If the participants
  are unknown, the header says so instead of looking like a 1:1.
- A delivered message names the sender's id (not in group DMs) and when it was sent.
- A message that arrives while Codex compacts or reviews is no longer lost: it stays pending and is
  retried with a growing delay. Only permanent errors become `failed`, and `--resolve` with
  `--outcome requeue` sends a failed or uncertain message again.
- The sender of a `failed` message gets one DM saying it was not delivered.
- Health is `degraded`, with the message IDs, when a message is failed or stuck. The `status` tool
  reports `down` when `health.json` is over 15 seconds old, and a failed health write no longer ends
  the listener.
- DMs and channels are scanned separately, so a failing channel no longer stops DMs. Failed scans
  wait longer each time and follow `Retry-After`. A backlog is delivered in small batches.
- A reply that times out says that it may have been sent.
- `setup.py` checks the settings before it writes anything and enables the plugin as its last step.
  Installing and `--disable` also work when the saved config is damaged.
- Running `setup.py` again keeps saved settings unless an option changes them. **An empty sender list
  now needs `--allow-anyone`**, also on the first re-run of an install that had no `--allow-from`.
- `--disable` keeps the settings, and keeps waiting messages for the next install. The export to
  `bus/events` now needs `--legacy-export`.
- A message sent in the same second as `--disable` is no longer lost: it is delivered after the next
  install.
- A waiting message is checked against the current sender, follow and channel settings before it is
  sent. One that no longer passes is kept as `filtered`, and the status shows its ID and the reason.
- New options `--gapfill-count`, `--gapfill-max`, `--gapfill-interval` and `--no-follow`.
- After a crash, `host.py` no longer refuses to start because another process now has the old host's
  process number.
- Files that Codex creates under `host.py` follow your own umask again instead of always being private.
- The README now says that after `/new` or a restart, messages keep going to the old session until you
  write the new id to `thread_id`.
- If the boot script fails, the agent is told to use `zbus dm --threads` to find unanswered messages.
- The test that reads `.gitlab-ci.yml` is skipped where that file is missing, as in the GitHub copy.

## 0.1.0

First standalone release.

- Push delivery of Zulip DMs and channel posts into a running Codex session, with
  `read`, `reply` and `status` tools.
- The marketplace name, driver script, boot script and delivery warning are settings.
- Tests that need the driver script are skipped unless `CODEX_DRIVER` is set.
