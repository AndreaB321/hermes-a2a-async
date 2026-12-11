# Status

Built on hermes-agent `8a257b680e`. Installed as an override in all eight homes on the operator's host since
2026-12-11 01:09 GMT.

## Unit tests

`scripts/run_tests.sh tests/plugins/test_a2a_*.py` gives 21 files and 310 tests, all passing.

## Live tests (2026-12-11, caller Maya = default profile, peer hassio-agent)

| Test | Requirement | Result |
|---|---|---|
| T1/T5 async long task (`sleep 1000` moved to a background process by the agent) | R1, R4 | Maya's call returned the task id at once. The task stayed open for 1005 s, past the 900 s window, and "FINE-T5" was injected into Maya's session 4 ms after the peer finished. |
| T2/T6 status and side question during the task | R2 | `a2a_task_get` returned `working` with the latest progress. `a2a_ask` answered with what the agent was doing and what was left. `a2a_task_list` showed the open task. |
| T3 cancel | R2 | `a2a_task_cancel` gave `canceled`. The peer's `sleep 300` process was gone afterwards, and nothing was injected into Maya. |
| T4 files | R3, R5.3 | 20 MB sent to the peer, whose sha256 matched. 5 MB returned via `[A2A_FILE]` into `a2a_files/<ctx>/`, then injected into Maya. Delivered 19 ms after the peer finished. |
| T7 blocking call | unchanged behaviour | `wait=true` returned "OK-T7" in the same turn. |
| T9 gateway restart mid-task | R4 | Maya received `failed: [interrupted: the agent's gateway restarted …]` once, after the restart. |
| Protocol overhead | R5.2 | Local Agent Card fetch and `GetTask`: under 1 ms (p50 0.3 ms). |

Bugs found live and fixed: the side question lacked the task's own request; an interim reply ended a task whose
command was still running in the background; an empty turn end at shutdown was reported as completed.

## Deployment on this host (2026-12-11)

- Override installed in all eight Hermes homes.
- Asynchronous by default: hone-agent, work-agent, te-agent and techbot (from the default profile); work-agent and te-agent (from techbot).
- Immediate (blocking): hassio-agent, email-agent. The remote peer stays blocking.
- techbot's SOUL tells it to end the turn after an async call and wait to be woken. The default profile keeps routing local work through kanban.

## Known limits

- Remote peers (another host): no file transfer, and calls default to blocking.
- Cancelling a task does not stop a background process the agent already started; the process's later reply is dropped.
- Local peers share the caller's gateway process: a restart fails their running tasks (reported to the caller).
- A deferred empty `send(..., notify=True)` still completes a task with empty text.
- `a2a_ask` depends on two private gateway-runner methods; `tests/test_a2a_ask.py` fails loudly if core renames them.
