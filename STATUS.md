# Status

Built on hermes-agent `8a257b680e`. Installed as an override in every Hermes home on the operator's host.

## Unit tests

`scripts/run_tests.sh tests/plugins/test_a2a_*.py` gives 25 files and 395 tests, all passing.
`bash scripts/test_a2a_override.sh` gives 35 checks, all passing.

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

## Known limits

- Remote peers (another host): no file transfer, and calls default to blocking.
- No restriction on which directories a file may be sent from: the calling agent can send any regular file it
  can read. A path allow-list is not implemented.
- An async call from inside an A2A task runs blocking; chained async calls are not supported.
- Cancelling a task does not stop a background process the agent already started; the process's later reply is dropped.
- Cancelling a blocking task that is queued behind another one marks it cancelled, but its queued message may
  still run later; its reply is dropped.
- The reply of a turn started by an older background process cannot be told apart from the reply of the running
  task's own process turn while that task is still open.
- Local peers share the caller's gateway process: a restart fails their running tasks (reported to the caller).
- A deferred empty `send(..., notify=True)` still completes a task with empty text.
- `a2a_ask` depends on two private gateway-runner methods; `tests/test_a2a_ask.py` fails loudly if core renames them.
- Delimiter neutralisation does not cover look-alike letters from other alphabets.
