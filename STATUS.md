# Status

Built on hermes-agent `722ffa4bc4` (2026-12-21). Installed as an override in every Hermes home on the operator's host.

## Unit tests

The plugin's tests, 46 files and 761 tests, all pass on the base commit (2026-12-22). The series is 78 patches.
`python scripts/check`, the lint that hermes-agent's CI runs, passes on it (21 checks, no blocking finding).
The three places that start a plain thread (`ask.py`, `follower.py`, the blocking fan-out in `tools.py`) run
their target in a scope they were given, and each carries an allowance comment that says so.
`bash scripts/test_a2a_override.sh` gives 104 checks, `python3 scripts/test_a2a_tasks.py` 41 tests,
`bash scripts/test_a2a_weekly_check.sh` 9, `python -m pytest monitor/tests` 27 and `npm test` in
`monitor/tests/page` 31, all passing. GitHub Actions runs these five on every pull request and every push to `main`, and a second job that checks `patches/`
against `plugin/a2a` and `tests/` (`scripts/check_patches_sync.sh`) and runs the plugin tests on `BASE_COMMIT`
(`.github/workflows/tests.yml`).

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
- the installer option `--monitor app|page|none`: `app` installs the data routes and the page on the Hermes
  host, `page` only the page (a Desktop app on another computer), `none` nothing.

Measured on the operator's host: a full rebuild of 604 tasks from a 762 KB audit log takes 20 ms, a poll with
no file changed 0.15 ms, and the payload for 24 hours is 13 KB. The data routes answer 401 without a login.

## Live view, second version (2026-12-22)

New: a map whose agents can be dragged, calls grouped by conversation with the turn reached, the detail beside
or over the list instead of below it, cards on a phone, a search box, formatted answers, the progress of a
running call, a button to the chat of a call, notifications, and questions counted apart from problems. The
plugin writes two more audit fields (`session`, `turn`) and the latest progress of a running task into its
pending record; calls made before that show none of the three. The tab for the deprecated `hermes dashboard` is
gone.

Checked in Chromium outside the app, with sample data and stand-ins for the app's controls: dragging with the
mouse and with a finger, a swipe beside an agent still scrolls, a click filters, the arrow keys move, and the
layouts at 390, 860 and 1400 px in light and dark.

## Review 3 (2026-12-12)

A review with live measurements on the operator's host (about 150 real turns) led to these changes, each with
tests that fail without it:

- **Plugin reload.** A force reload of the plugins in a running gateway left every `a2a_call` of that profile
  blocking until a restart: the tools ran in new module objects and found no follower. The registries both
  module generations need now live outside the reloaded modules (`process_state.py`).
- **Fan-out.** Blocking `a2a_orchestrate` in mode `first` waited for the slowest peer; it now returns at the
  first success, discards late replies and cancels a late task that is still open. Group CancelTasks go out
  together, off the caller's path. The blocking fan-out sends the peer's `tenant`.
- **Follower.** A pending task expires after `async_max_age` (default 24 hours) and is delivered as lost. The
  tick no longer sends GetTask for a task whose stream is alive, polls the others together with a 10 s timeout
  and still checks every tick that the peer is configured. The resubscribe backoff starts again after a stream
  that stayed open. A chained result that arrives while the caller's turn still runs is retried after
  0.25 s (doubling), not at the next 30 s tick: measured live, a chained async call took 20 to 24 s before this.
- **Server.** Listen backlog 128 (it was 5: 300 simultaneous connections left 44 waiting over a second).
  Status queries have their own rate-limit bucket. A push is sent off the reply's thread; a resumed task keeps
  its push config; one terminal state wins when CancelTask races the final reply.
- **Client.** The Agent Card is kept for 5 minutes (a failed fetch for 30 s), with the signature still checked
  on every call. An accepted task that cannot be followed is cancelled and reported, not left running.
- **Files and stores.** Returned `[A2A_FILE]` files pass the outbound guard. The clean-up rotates the audit log
  at 10 MB, cuts conversation logs idle for 30 days to their owner line and removes old `*.failed` and `*.tmp`
  files.
- **Repository.** CI runs the plugin tests and checks that `patches/` matches `plugin/a2a`; the monitor reads
  audit logs incrementally and keeps 8 days; the installer edits a symlinked `config.yaml` through its link.

Measured before the changes: Agent Card, GetTask and ListTasks 0.2 to 0.3 ms; an async task accepted in 6 to
17 ms; a full turn with no tool 1.1 to 2.0 s, of which the model 0.7 to 1.5 s; seven agents at once 3.5 to
5.8 s per turn, because all profiles share one gateway process.

Two independent reviews of the changes: the first found two regressions and two low-severity items, all
fixed; the second passed with three low-severity items, two fixed and one listed below.

## After the first weeks of use (2026-12-22)

107 calls between 13 and 22 December. What they showed, and what changed:

- **One result was lost.** The gateway had closed the caller's chat, and the follower gave up after 20 refusals
  (10 minutes). A refused result is now held for up to 7 days and delivered when the chat is opened again.
- **10 of 11 questions were overwritten.** The orphan sweep failed a task that was waiting for input and replaced
  the peer's question. Such a task now keeps it. The task view shows a held result as `undelivered`.
- **The override hid upstream fixes** made after its old base: inert `@file:` references in peer text, the origin
  check of the card's RPC URL, a negative `Content-Length`, abandoned turns. The series is now on top of them,
  and `scripts/a2a_weekly_check.sh` reports the next such change.
- `@file:` references are now also inert in a peer's reply and in the ids a peer chooses.

One independent review: one high and two medium findings, four low; all fixed. A fan-out member's text read
with `a2a_task_get` still comes again in the group's combined message.

## No provisional answers (2026-12-25)

- The reply to an accepted async call ended with "carry on with other work", and callers answered the user before the
  result. The reply now asks for one short line and no provisional answer, hypothesis or summary of the request.
- The same rule belongs in the caller's `SOUL.md` (README, "Instructions for the calling agent").
- Live, after the restart, two orchestrator profiles with both changes: each closed the turn with one line (139 and
  111 characters) although the question asked for an opinion. A follow-up question during the wait got "I do not know
  yet". One of the two then gave one full answer after the result; the other run was cancelled before its result, so
  its final answer was not observed. One run each.

## Known limits

- A plugin reload keeps the running follower and adapter; their code is replaced only by a gateway restart.
- After the audit log is rotated, the task view and the live view no longer show lines that moved to
  `a2a_audit.jsonl.1`.
- A CancelTask that arrives just after an input-required outcome was recorded succeeds, and the peer can still
  receive the input-required push afterwards.
- Remote peers (another host): no file transfer, and calls default to blocking.
- Run and tested on Linux only. On Windows the conversation logs are not locked (there is no `fcntl`). Outside
  Linux the file guard takes the opened file's path from `realpath`, not from the descriptor.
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
