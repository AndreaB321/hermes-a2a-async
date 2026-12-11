# A2A Platform Plugin — Design

Consolidates the entire A2A (Agent-to-Agent) feature cluster (#514 and friends)
into one **plugin** with **zero core edits**, built on capabilities the current
codebase already exposes. Implements **A2A Protocol v1.0** (JSON-RPC binding).

## Why a plugin, not a core feature

Earlier A2A attempts (#4135, #4948, #4952, #11025) added a standalone server
package (`a2a_adapter/`) and/or patched `gateway/run.py` + `gateway/config.py`.
Since then the codebase grew `ctx.register_platform()` (the plugin
platform-adapter API — used by irc, line, teams, ntfy, simplex, …) and
`ctx.register_tool()`. That makes the standing policy achievable: **plugins
must not touch core files.** A2A now lives entirely under
`plugins/platforms/a2a/`.

## Two directions

### Outbound — client tools (`a2a` toolset)
- `a2a_discover(url)` — fetch + summarize a peer's Agent Card (v1.0
  `supportedInterfaces` aware, tolerates 0.3 cards).
- `a2a_call(agent, message, context_id?)` — send a JSON-RPC `message/send`
  task to a peer, return the reply. Multi-turn via `context_id` (carried
  inside the Message per v1.0). Surfaces `TASK_STATE_INPUT_REQUIRED` so the
  model knows to answer and continue the context. Async (`wait: false` or
  peer `async: true`): `returnImmediately`, a pending record under
  `<profile home>/a2a_pending/`, and the result injected later by the
  follower (below); blocking fallback when the profile has no running
  follower, no `allow_gateway_injection` grant, or no caller session.
- `a2a_list()` — configured peers + persisted conversations + metrics.
- `a2a_history(context_id, limit?)` — recall a persisted conversation
  (this is the production consumer of the persistence layer).
- `a2a_orchestrate(capability, message, mode?)` — fan-out one task to every
  configured peer advertising a capability. Modes: `all` (every reply),
  `first` (first success), `best` (longest successful reply — a deliberately
  coarse heuristic; errors never win, and an all-error fan-out reports the
  failures instead of picking one).
- `a2a_task_get(task_id, agent?)` / `a2a_task_cancel(task_id, agent?)` —
  `GetTask` / `CancelTask` on the peer, never `SendMessage` (no anti-loop
  turn, no outbound count). Peer, RPC URL, tenant and auth come from this
  profile's pending record of the task, else from `agent` (card fetched and
  signature-checked as for `a2a_call`, `_peer_endpoint`). get stores the state
  it saw on the record; cancel marks the record `caller_cancelled` BEFORE the
  request (so the follower cannot inject the CANCELED result in between) and
  clears the mark when the peer does not confirm `canceled`.
- `a2a_task_list()` — this profile's `a2a_pending/*.json` (the directory is
  under the profile home, so other profiles' calls never show).
- `a2a_ask(task_id, question, agent?)` — `hermes/askTask` on the peer, peer
  resolved as for `a2a_task_get`; waits up to 75 s (the peer gives up at 60).
  A `method not found` answer is reported as "peer does not support side
  questions".

Peers resolved from `config.yaml` → `a2a_agents`, or a direct URL.

### Inbound — platform adapter
- Stdlib `http.server` on a daemon thread (no asyncio loop needed at
  `register()` time — sidesteps the a2a_fleet "register outside a loop" bug
  class that killed inbound serving in forks). The request handler is a
  module-level class (`A2ARequestHandler`) reached through
  `server.adapter`, so RPC handlers are unit-testable without HTTP.
- Agent Card at `GET /.well-known/agent-card.json` (canonical v1.0 path; legacy `agent.json` also answers) (v1.0: `supportedInterfaces[]`,
  `provider`, `capabilities.extendedAgentCard`). **Dynamic**: skills are
  built from the live tool registry at serve time
  (`A2A_ADVERTISED_TOOLSETS` / `extra.advertised_toolsets` restricts them).
- JSON-RPC methods: `message/send`, `message/stream` (SSE), `tasks/get`,
  `tasks/list`, `tasks/cancel`, `tasks/subscribe`,
  `tasks/pushNotificationConfig/create` (legacy `set` names accepted).
- **Hermes extension `hermes/askTask`** (not in the A2A spec): params `taskId`,
  `question`; result `{answer}`. Same auth, trust, rate limit and per-caller
  task scoping as `GetTask`; not a message, so no anti-loop turn and nothing
  written to the conversation log (one `ask` audit line). Only a running
  return-immediately task of this adapter is answered; any other gets
  `-32053` "task not running (state: ...)". The question is framed with
  `security.wrap_inbound`, answered by `agent/side_question.py`
  `answer_side_question` (the `/btw` path: a tool-less cache-parity fork of
  the live agent, else a one-shot call) on a snapshot of the task's session
  (the live agent's `_session_messages`, else the stored transcript), with a
  60 s limit (the fork is interrupted when it passes); the answer is
  redacted with `security.redact_outbound`. The inputs come from two private
  `GatewayRunner` helpers `/btw` uses (`_resolve_session_agent_runtime` with
  `record_notice=False`, `_cached_agent_for`), reached through
  `adapter.gateway_runner` in `ask.py` only; when they are missing the call
  answers `-32054` with a clear message, and a test asserts they still exist
  on the real class.
- **Live-session injection (the #11025 insight):** inbound tasks route through
  the normal `MessageEvent` → `handle_message` path keyed by the A2A
  `contextId`, so the agent that answers is the same one serving the user —
  full memory/context, not a clone. The reply returns through `adapter.send()`,
  which fulfils the pending per-**task** `Future` the HTTP request is blocked
  on. Only a `notify` send is a final reply, and it completes the task its
  `reply_to` names: the base adapter anchors a turn's final reply to the
  event's `message_id` (the task id) and an inline command reply (`/stop`
  acknowledgement, any slash-command answer, also sent with `notify`) to the
  command's own event, so a command reply completes no task. A `notify` send
  with no anchor falls back to the context's oldest pending task (per-context
  FIFO). `on_processing_complete` resolves failures/cancellations promptly.
- **Task store:** every task (including terminal ones, bounded to the last
  500) stays queryable via `tasks/get` / `tasks/list`, and `tasks/subscribe`
  reattaches to a running task's stream via store watchers. A watchdog fails
  orphaned tasks after 5 minutes (idempotent transitions — no double
  counting in metrics).
- **Return-immediately tasks** (`configuration.returnImmediately: true` or
  `blocking: false`, local agent only): dispatched like any task, answered at
  once as WORKING, and recorded by a per-task waiter thread (run in the
  adapter's profile scope) whenever the reply comes — no reply window.
  `tasks/subscribe` on one waits until it is terminal. One live async task per
  context: a new message there is REJECTED `context busy`, because busy mode
  `steer` would fold it into the running turn and it would never get its own
  reply. The watchdog fails such a task only after the orphan grace AND when
  the base adapter holds no running or queued turn for its session key
  (`_active_sessions` / `_pending_messages`, read-only); an unknown session key
  is never failed.
- **Background work of an async task:** the terminal tool caps foreground
  commands, so the agent may move a long one to a background process and end
  its turn with an interim answer, then answer for real in the turn the
  gateway starts when the process exits (that turn's event id is not the task
  id). So when a return-immediately task's final reply arrives (notify send,
  held reply released by `on_processing_complete`, or a streamed final text)
  while its session key owns a running process with `notify_on_complete`
  (`process_registry.list_sessions(session_key=...)`, read-only), the task is
  not completed: it stays WORKING, the reply becomes its progress prefixed
  `waiting for background process: `, and it is marked awaiting. The next
  final reply on its context, whatever its anchor, is the task's reply and is
  checked the same way (a process still running keeps it waiting). Interim
  sends stay progress. The orphan sweep skips an awaiting task; instead the
  watchdog completes it with the reply it has once its session has run no
  such process and no turn for 10 minutes. Blocking tasks are unchanged.
- **Progress (`on_interim_message`):** `register()` subscribes the core
  `on_interim_message` hook, which fires only for the agent's own mid-turn
  assistant text (`agent/stream_delivery.py::_emit_interim_assistant_message`).
  Approval prompts, busy acks, tool progress and plugin/system notices go
  through `send()` instead (non-notify sends, ignored), so they never become
  progress; the `_interim_send` metadata flag is NOT used because those
  notices set it too. The hook runs on its own worker thread in a copy of the
  agent thread's context, where the gateway bound the turn's session vars:
  `HERMES_SESSION_PLATFORM == "a2a"` selects A2A turns and
  `HERMES_SESSION_CHAT_ID` is the context id. Each connected adapter
  (`_live_adapters`) maps the context to its oldest pending task (the one
  whose turn runs, the same rule `send()` uses), redacts with
  `security.redact_outbound`, caps at 2000 chars and calls
  `TaskStore.set_progress`: the record's `progress` (state WORKING) is what
  `to_task` puts in `status.message` while the task is not terminal, and it
  is queued to every listener (`listen`/`unlisten`). SubscribeToTask and
  SendStreamingMessage listen while they wait and write each text as a
  WORKING `statusUpdate`; a new subscriber is primed with the latest one. A
  repeated text is dropped, so several registrations of the hook (one per
  profile plugin manager) push it once. Tasks forwarded to another profile
  (`_forward_to_profile`) are not covered: they hold no pending entry here,
  so `note_progress` finds no task for their context.
- **input-required:** the platform hint tells the agent to start a reply with
  `[INPUT_REQUIRED]` when it needs clarification; the adapter maps that to
  `TASK_STATE_INPUT_REQUIRED` with the question in `status.message`.
- **Push notifications:** config accepted inline in `message/send`
  (`configuration.taskPushNotificationConfig`) or via the create method
  (returns `configId` + `createdAt`). On terminal transition the callback
  receives a v1.0 `StreamResponse` (`statusUpdate`) payload, HMAC-SHA256
  signed (`X-A2A-Signature`, secret `A2A_PUSH_SECRET` falling back to the
  bearer token), with SSRF-guarded callback URLs.

## v1.0 wire format notes
- Task states / roles are SCREAMING_SNAKE_CASE (TASK_STATE_*, ROLE_*).
- Parts are member-presence discriminated — no kind field. All three
  Part types are supported: text (text + mediaType), file
  (url|raw + filename + mediaType), and data (data + mediaType).
  extract_text renders file/data Parts into the text stream (URL +
  filename for files, JSON for data) so the agent sees them; it also
  accepts v0.3 (kind) and pre-0.3 (type) shapes from older peers.
  Outbound replies are still text-only — the agent produces text, and
  file/data Parts are for inbound richness.
- Push notification config: full CRUD — create (inline in message/send
  via configuration.taskPushNotificationConfig, or via the create
  method), get, list, delete. Each config has a configId and createdAt.
  One config per task (v1.0 allows multiple; we keep one).
- SSE events are StreamResponse objects (statusUpdate / artifactUpdate
  members); stream closure signals the terminal state — no final field.
- contextId lives inside the Message (legacy top-level accepted inbound).
- Timestamps are ISO 8601 with millisecond precision; Tasks carry
  createdAt / lastModified.
- Error codes: A2A-reserved codes are used only with their spec semantics
  (`-32001` TaskNotFound, `-32002` TaskNotCancelable); custom errors sit at
  `-32050..-32052` (unauthorized / rate-limited / untrusted).

## Security (on by default)
- **Bind safety:** no token configured (`A2A_BEARER_TOKEN` or
  `A2A_PEER_TOKENS`) ⇒ bind `127.0.0.1` only. A token alone does not widen
  the bind; remote exposure requires token **and** explicit `A2A_HOST`.
- **Peer identity:** `A2A_PEER_TOKENS="alice:tok1,bob:tok2"` gives each peer
  its own credential; the matched name is the authenticated identity used
  for rate limiting, the trust gate, message framing, and audit. A shared
  `A2A_BEARER_TOKEN` authenticates as `ip:<addr>`. Nothing in the request
  body can assert identity. Comparisons are constant-time.
- **Trust gate:** `A2A_TRUSTED_PEERS` (or config `a2a.trusted_peers`)
  optionally restricts which authenticated identities may run tasks.
- **Injection filters:** ALL inbound text (including `/`-prefixed — remote
  peers can never reach operator slash commands) is defanged (ChatML /
  role-prefix / override patterns → `[filtered]`) and framed with a privacy
  prefix marking it untrusted peer input.
- **Outbound redaction:** credential-shaped strings (`sk-…`, `ghp_…`, JWTs,
  bearer tokens, emails) scrubbed before anything leaves.
- **Rate limiting:** sliding window per authenticated identity
  (`A2A_RATE_LIMIT`/min).
- **Anti-loop:** per-context turn cap (`A2A_MAX_PINGPONG_TURNS`, default 5,
  hard max 20) rejects (v1.0 `TASK_STATE_REJECTED`) runaway agent↔agent
  ping-pong; `tasks/cancel` resets the counter for the task's context.
- **Audit log:** append-only `~/.hermes/a2a_audit.jsonl` for every exchange.

## State placement
Task store, turn tracker, and rate limiter are **adapter-instance** objects
(classes in `protocol.py`). The metrics counter bag stays a module singleton
because it is intentionally shared between the inbound adapter and the
outbound client tools (`/metrics` and `a2a_list` report both directions).

## Async results (`follower.py`)
`register(ctx)` stores each profile's `PluginContext` keyed by profile home
(`hermes_home_key`, read under the plugin manager's home scope); the adapter's
`connect()` starts that profile's follower in the adapter's own profile scope
and `disconnect()` stops it. One `PluginManager` per profile means one context
per home, and injection authority comes from that manager's home, so a
result is always injected with the context of the profile whose pending
record it is — never the process's launch profile. The follower runs one
daemon thread per followed task (`SubscribeToTask`, resubscribe with backoff,
GetTask fallback) plus one tick thread (rescan the pending dir, GetTask every
pending task, retry refused injections). Records are keyed by peer, RPC URL and task id.
Once per process run: `_deliver` checks and
updates an in-memory delivered set and deletes the record under one lock, and
stop takes the same lock, so stream + poll + reload cannot inject twice. A crash between an accepted
injection and the tombstone rename delivers the result again after restart.
Injection prefers the caller's `session_key` (captured like kanban's notify
target); the `SessionSource`-shaped origin is used only when no key was
captured. The injected text ends with a note that it is a remote agent's
reply, not the user's message. Progress updates (non-terminal `statusUpdate`s)
are ignored: the stream keeps waiting for a terminal state. A CANCELED result
whose record is marked `caller_cancelled` (by `a2a_task_cancel`; the mark is
re-read from the file, so a tool in another process counts) is dropped
without injection: the record is deleted and the task counted delivered.

## File transfer (`exchange.py`, same host only)

All local agents run as one Unix user in one gateway process, so a file moves as a copy
through one shared folder, `<root>/a2a_exchange/<context_id>/`. `<root>` is
`get_default_hermes_root(home=get_hermes_home())`: it strips a `profiles/<name>` suffix, so the
default profile and every named profile resolve the same folder. On the wire a file is a v1.0
Part `{url: file://..., filename, mediaType, metadata: {size, sha256}}`.

- **Sender** (`tools.py`): files are checked (regular, last component not a symlink, ≤100 MB, ≤10), refused for a non-loopback
  peer URL and again for a non-loopback RPC URL from the card. `exchange.outbound_refusal` refuses a
  protected file on its real path: `agent/file_safety.get_read_block_error`, the gateway's media-delivery
  deny-list (`gateway/platforms/base._path_under_denied_prefix`), any file of a Hermes home (the deepest
  one containing it) outside `SENDABLE_HOME_AREAS`, and a file with `st_nlink > 1`; a check that raises
  refuses the file, and the refusal is audited. It blocks direct sending and symlink or hard-link
  disguises; an agent with the terminal tool can still copy a secret elsewhere and send the copy.
  Staging copies the checked real path and refuses it unless the opened file has the checked device
  and inode. Accepted files are staged as
  `<context>/<message id>-<name>`. The context id is generated before staging; an unsafe one is refused before anything is written,
  and staged copies are removed when the send is refused.
- **Receiver** (`adapter._receive_files`): a part is accepted only when its path lies inside the
  exchange folder of the message's own context, every component below the exchange root opens
  with `O_NOFOLLOW` (no symlink, file or parent), the file is regular, and size and sha256 match.
  It is copied (hashed while copied) into the receiving profile's
  `cache/documents/`; the agent gets that path, never the sender's. Inline `raw` parts (within the
  1 MiB body cap) are saved there too. Refusals become `[file refused: <name>: <reason>]` notes.
- **Results**: `[A2A_FILE] <path>` lines of the final reply and attachments sent during the turn
  (`send_document` / `send_image_file` / `send_voice` / `send_video` collect paths for the running
  task of the context). The base adapter sends a turn's attachments after its final text, so while
  the turn runs `send()` holds the final reply until `on_processing_complete` (30 s backstop);
  outside a running turn it resolves at once as before. A result file is accepted only when its
  realpath lies inside the task's own context folder; it is copied into `<context>/out/` and
  returned as a `files` artifact. Bare paths in an A2A reply stay text (`extract_local_files` is
  a no-op here).
- **Caller**: the blocking reply and the follower (poll, stream artifacts, final Task) verify the
  file parts with the receiver's checks and copy them into `<profile home>/a2a_files/<context_id>/`.
- **Clean-up**: files under the exchange root and `a2a_files/` whose later of mtime and ctime is
  older than 7 days, on adapter start
  and every 6 h from the follower tick.

## Persistence (survives compaction)
A2A conversations are written to `~/.hermes/a2a_conversations/<context>.jsonl`,
outside the context-compaction pipeline — compaction and restarts can't lose
them (#11025 requirement). The `a2a_history` tool recalls them by context id.

## Requirements traced to the cluster

| Source | Requirement | Where |
|---|---|---|
| #514, #23871, #4135 | Agent Card discovery | `protocol.build_agent_card`, adapter GET |
| #4135, #14559, #8948 | Client: discover / call / list | `tools.py` |
| #11025 | Live-session injection (not a clone) | `adapter._prepare_task` |
| #11025 | Privacy filters + outbound redaction + audit | `security.py` |
| #11025 | Conversation persistence outside compaction | `protocol.persist_message`, `a2a_history` |
| #514, #11025 | Auth, localhost-default | `security.authenticate`, `resolve_bind_host` |
| #56434 | Trusted peer approval | `security.is_trusted_peer` |
| #56435 | Task completion notifications | push notifications (`_send_push_notification`) |
| #25176, #689 | Agent↔agent messaging across machines | client tools + inbound adapter |
| #7517 et al. | Multi-peer orchestration | `a2a_orchestrate` |

## Deliberately out of scope (future, not this pass)
- **a2a-sdk / gRPC + HTTP+JSON bindings.** Only the JSONRPC binding is
  served; the card advertises exactly that.
- **`tenant` field, extended Agent Card, `stateTransitionHistory`.**
- **True task abort for blocking tasks:** `CancelTask` on a running
  return-immediately task stops its turn as `/stop` does: the runner's
  `_interrupt_and_clear_session` (hard interrupt of the agent thread, run
  generation bumped, slot dropped; reached through `adapter.gateway_runner`,
  skipped when absent), then `cancel_session_processing` of the task's
  session (which alone cancels only the asyncio handler, not the executor
  thread running the tool loop). The task's async row is read before its
  Future resolves, since the waiter thread releases it at once. It marks
  it CANCELED, and a final reply the turn still sends completes nothing (its
  task id is no longer pending). Every task of a context shares its gateway
  session, so a blocking task's turn is stopped the same way only when that
  task is the context's running one (its oldest pending task still waiting,
  its reply not held for attachments), decided under the pending lock before
  it is marked CANCELED. The runner's interrupt discards the events queued
  behind that turn whatever `discard_pending` says, so the other pending
  tasks of the context end FAILED at once, with a text naming the cancelled
  task. A blocking task queued behind another one's turn is only marked
  CANCELED and its waiter resolved: the running turn goes on, and its own
  turn, if it still runs, completes nothing. The caller's follower injects a
  short "cancelled" note for a CANCELED result.
- **DID / Ed25519 identity, OAuth2 scopes, x402 micropayments** (#14559
  bindu) — heavy, niche; revisit if there's real demand.

## Files
```
plugins/platforms/a2a/
├── plugin.yaml      # manifest (kind: platform)
├── __init__.py      # register(): platform adapter + client tools
├── adapter.py       # inbound A2A v1.0 server (stdlib http.server)
├── tools.py         # outbound client tools
├── follower.py      # follows async tasks, injects their results
├── exchange.py      # same-host file exchange
├── ask.py           # side question on a running task (hermes/askTask)
├── card_signature.py # Agent Card signing and verification
├── protocol.py      # Agent Card, JSON-RPC framing, task store, persistence
├── security.py      # auth/identity, injection filters, redaction, audit
├── DESIGN.md
└── README.md
```
