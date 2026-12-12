# Status

Built on hermes-agent `8a257b680e`. Installed as an override in every Hermes home on the operator's host.

## Unit tests

`scripts/run_tests.sh tests/plugins/test_a2a_*.py` gives 31 files and 612 tests, all passing, on the base commit,
on hermes-agent `9c2fd4d5c0` and on `1ff481fcaa` (2026-12-12). The series is 45 patches.
`python scripts/check`, the lint that hermes-agent's CI runs, passes on the patch series (25 checks). Two advisory
notes remain, on the two places that start a plain thread (`ask.py`, `follower.py`).
`bash scripts/test_a2a_override.sh` gives 93 checks, `python3 scripts/test_a2a_tasks.py` 33 tests and
`python -m pytest monitor/tests` 15 tests, all passing. GitHub Actions runs these three suites on every pull
request and every push to `main` (`.github/workflows/tests.yml`).

## Live tests (2026-12-11, first version, before the review fixes below)

The caller was the default profile and the peer a local agent profile.

| Test | Requirement | Result |
|---|---|---|
| T1/T5 async long task (`sleep 1000` moved to a background process by the agent) | R1, R4 | The call returned the task id at once. The task stayed open for 1005 s, past the 900 s window, and "FINE-T5" was injected into the caller's session 4 ms after the peer finished. |
| T2/T6 status and side question during the task | R2 | `a2a_task_get` returned `working` with the latest progress. `a2a_ask` answered with what the agent was doing and what was left. `a2a_task_list` showed the open task. |
| T3 cancel | R2 | `a2a_task_cancel` gave `canceled`. The peer's `sleep 300` process was gone afterwards, and nothing was injected into the caller. |
| T4 files | R3, R5.3 | 20 MB sent to the peer, whose sha256 matched. 5 MB returned via `[A2A_FILE]` into `a2a_files/<ctx>/`, then injected into the caller. Delivered 19 ms after the peer finished. |
| T7 blocking call | unchanged behaviour | `wait=true` returned "OK-T7" in the same turn. |
| T9 gateway restart mid-task | R4 | The caller received `failed: [interrupted: the agent's gateway restarted …]` once, after the restart. |
| Protocol overhead | R5.2 | Local Agent Card fetch and `GetTask`: under 1 ms (p50 0.3 ms). |

Bugs found live and fixed: the side question lacked the task's own request; an interim reply ended a task whose
command was still running in the background; an empty turn end at shutdown was reported as completed.

## Review fixes (2026-12-11)

A code review of the first version led to these changes, each with tests that fail without it:

- An async call made from inside an A2A task, or from a session that cannot be woken later, runs blocking.
  Before, the result of a chained call (A calls B, B calls C async) was lost.
- Pending records are keyed by peer, RPC URL and task id. Records written by the first version still load.
- The follower survives a malformed answer, follows at most 50 pending tasks per profile, and sends no
  credentials for a record whose peer was moved to another endpoint in the config.
- File exchange: a symlinked source, an unsafe context id and a symlinked context folder are refused; staged
  copies are removed when the send is refused; the size and count limits have tests.
- An async task waits only for background processes started after it began. A stale attachment timer can no
  longer release a later reply early.
- `CancelTask` stops a turn only when it belongs to the cancelled task. Tasks queued behind a cancelled running
  task fail at once. The one-async-task-per-context check is atomic.
- The side question carries the peer's request filtered and marked as untrusted, read from the right profile.
  Peer-chosen states and ids are shown only as known states and safe labels. Frame delimiters are neutralised
  in variant spellings.
- Installer: safe `config.yaml` edit with a backup, `remove` also drops the `plugins.enabled` entry, unknown
  arguments are refused, `status` reports a missing base commit.

## Live tests after the review fixes (2026-12-11)

The caller was the default profile and the peer a local agent profile; the request was a read-only status check.

| Test | Result |
|---|---|
| Blocking call | The answer came back in the same turn, 67 s after the user's request. Request and reply are in both audit logs and in the saved conversation. |
| Async call | The caller answered the user after 12 s and ended the turn. The peer worked for 48 s. The result was injected into the same chat 17 ms after the peer finished, and the caller reported it 68 s after the user's request. |
| Same request through a Kanban card, for comparison | 142 s in total, of which 47 s waiting for the dispatcher. |
| A newly enabled peer | An async task sent with the caller's token was accepted at once and completed; a wrong token was refused with HTTP 401. |
| Core updates | hermes-agent was updated twice during the day (`7e0c21cc20`, then `19ff1bea80`). `status` reported no change to the bundled plugin, and the 395 tests passed against both. |

The comparison with Kanban is in `README.md`.

## File guard and lint (2026-12-11)

- `a2a_call(files=[...])` refuses protected files: credential stores in the user's home and in every Hermes home,
  system paths, files with more than one hard link, and everything inside a Hermes home except its work areas.
  The decision is made on the opened file (its path is read from the descriptor), so a symlinked or swapped
  parent directory cannot hide the target. One protected file refuses the whole call, and each one gets a line
  in `a2a_audit.jsonl`. 50 tests, which fail without the guard. Two independent reviews: the first found two
  ways around the guard, both fixed; the second passed it with five low-severity items, all fixed.
- The series passes hermes-agent's lint: narrower `except` clauses or logged tracebacks, type narrowing,
  BOM-tolerant reads, tests that wait on a condition instead of sleeping, shared fixtures in `conftest.py`.
  No test was removed; each rewritten test was shown to fail when the behaviour it covers is broken.

## Live tests of the file guard (2026-12-11)

Installed in every profile that already had the override, then tested with the default profile as the caller
and a local agent profile as the peer.

| Test | Result |
|---|---|
| The installed guard called directly on real files, nothing sent | Refused: the root `.env`, `auth.json` and `config.yaml` (credential store), `SOUL.md`, a config backup and `a2a_audit.jsonl` (Hermes home file), a peer profile's `.env` and `SOUL.md`, a file in `~/.ssh` (credential store), `/etc/hostname` (system path). Accepted: a file in `/tmp`. |
| The caller agent sends an allowed file | The peer received it and returned its sha256, which matched the local file. |
| The caller agent sends the same file together with the root `.env` | The tool returned "is a protected Hermes or credential file (credential store) and cannot be sent to another agent; nothing was sent". No file was staged in `a2a_exchange/`, the peer received no request, and the caller's audit log has one line `file refused (credential store): <path>`. |

## Agent management features (2026-12-12)

- **Chained async calls.** An agent serving an async task may itself call a peer async (A calls B, B calls C).
  B's task stays open until C's result has been delivered to B's session and B has answered; at most 3 hops,
  deeper calls run blocking. The caller of B must be authorised for B's gateway (`A2A_ALLOWED_USERS` or
  equivalent), otherwise the call runs blocking and says why.
- **Resume after a gateway restart.** An async task interrupted by a gateway stop is recorded in
  `a2a_inbound/` and run again once at the next start, with a notice that the gateway restarted. It fails as
  interrupted when it was already resumed once, is older than 24 hours, or `resume_after_restart: false` is
  set. Blocking tasks still fail at the stop.
- **Cancel stops background processes.** `CancelTask` also stops the background processes the task's turns
  started (not those of an earlier task of the same context).
- **Async fan-out.** `a2a_orchestrate` with `wait=false` (or when every matched peer is async) sends to all
  peers at once and delivers ONE combined result; mode `first` cancels the others once one has succeeded.
- **Audit fields.** Audit lines carry the message id, the mode, the state, the context id and the event, so a
  caller's line and the peer's lines of one task can be joined exactly. `scripts/a2a_tasks.py` uses them.

Three review rounds; every finding that was reproduced has a test that fails without its fix.

## Live tests of the agent management features (2026-12-12)

Run on the operator's host after installing in the homes that already had the override. The requests were
synthetic (arithmetic, `sleep`, a fixed word).

| Test | Result |
|---|---|
| Chained async call: caller, a first agent, a second agent that runs `sleep 25` | The first agent's task stayed `working` while the second worked and completed with the second agent's answer 36 s after the request. |
| Cancel with a background process | The task had started one background `sleep` and one in the foreground; after `CancelTask` the task was `canceled` and both processes were gone. |
| Gateway restart during an async task | After the restart the task was resumed and completed with the right answer; no record was left in `a2a_inbound/`. |
| Async fan-out (one peer matched the capability) | The call returned the group id at once; the combined result was injected into the caller's session when the peer finished. |
| File guard regression | Sending the root `.env` was refused, nothing was sent, one `refused` audit line. |

Bugs found live and fixed, each with a test: a successful chained task ended as failed on a gateway with a
session authority (the result turn's reply was not recognised); a resumed turn was read as "ended without a
reply" because the gateway queues inbound messages while it starts; the resumed turn reused the message id of
the first turn, which the gateway refuses.

## Live view (2026-12-12)

The `a2a-monitor` package (`monitor/a2a-monitor/`) shows the tasks of `scripts/a2a_tasks.py` live:

- read-only data routes, `GET /api/plugins/a2a-monitor/tasks` and `/task`, mounted by the gateway; they read
  the audit logs and async records and keep the joined tasks until one of those files changes;
- a page for the Webapp and the Desktop app (`desktop/plugin.js`), which polls the data routes every 2 seconds
  while it is on screen;
- the older tab for `hermes dashboard` (`dashboard/dist/`);
- the installer option `--monitor app|page|none`: `app` installs the data routes and the page on the Hermes
  host, `page` only the page (a Desktop app on another computer), `none` nothing.

Measured on the operator's host: a full rebuild of 604 tasks from a 762 KB audit log takes 20 ms, a poll with
no file changed 0.15 ms, and the payload for 24 hours is 13 KB. The data routes answer 401 without a login.

## Known limits

- Remote peers (another host): no file transfer, and calls default to blocking.
- The file guard stops direct sending. An agent that has the terminal tool can still copy a secret to an allowed
  place and send the copy; the content of a file is not scanned.
- The file guard follows hermes-agent's own deny-lists, so every file under `~/.config` is refused, and a Hermes
  home placed under `/var/lib` or `/var/run` can send nothing.
- A chained result turn that streams its reply, or ends with no reply, on a gateway with a session authority
  is failed after 10 minutes.
- A fan-out made from inside an A2A task runs blocking. The live fan-out test reached one peer only.
- Cancelling a task does not stop processes handed to a subagent.
- Resumed tasks are dispatched at start without pacing. A task received in the first seconds of a start is
  held by the gateway until its startup restore ends; if the gateway drops it, the task fails as orphaned.
- The installer needs a `python3` with PyYAML first on `PATH`; with another one it stops after the first home.
- Cancelling a blocking task that is queued behind another one marks it cancelled, but its queued message may
  still run later; its reply is dropped.
- The reply of a turn started by an older background process cannot be told apart from the reply of the running
  task's own process turn while that task is still open.
- Local peers share the caller's gateway process: a restart fails their running tasks (reported to the caller).
- A deferred empty `send(..., notify=True)` still completes a task with empty text.
- `a2a_ask` depends on two private gateway-runner methods; `tests/test_a2a_ask.py` fails loudly if core renames them.
- Delimiter neutralisation does not cover look-alike letters from other alphabets.
- The first install of the monitor needs a gateway restart: the data routes are mounted only at start.
- Audit logs are never rotated.
