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
  Inside a turn serving an inbound async task the call may be async too
  (chain A -> B -> C, `chain.py`): the record names the inbound task and
  its hop; the task stays working while calls are outstanding, a result
  counting until its injected turn ends. That turn is recognised exactly,
  never as "another turn on the context" (a process notice of the task's
  own background process may run first): under a session authority (every
  production gateway) the gateway runs it in the session's FIFO with no
  adapter guard and no `on_processing_complete`, and its reply reaches
  `send()` anchored to nothing (an internal event), so its end is read in
  `send_final_ledgered`, whose event id is the producer identity
  `["plugin", plugin id, session key, nonce]` for this plugin and the
  task's session; without an authority, `on_processing_complete` sees the
  event carrying this plugin's `hermes_plugin_injection` marker. A result
  turn ending with no reply under an authority is seen by nothing: its
  mark is dropped after 10 min (not while the runner's
  `_is_session_running` still reports the session's turn) and the task
  then fails. The delivery gate also asks that runner predicate, so a
  result is never injected while the calling turn runs. One
  result turn at a time per task; a result turn ending with no reply fails
  a task that waits for nothing else; results go only into a still-open
  task (else retired and cancelled at the peer); the calling peer must
  pass the gateway's injection authorization (`A2A_ALLOWED_USERS`, ...)
  when the call is made and again at delivery (else the call is retired
  and the task fails), and the hop must be below 3.
- `a2a_list()` — configured peers + persisted conversations + metrics.
- `a2a_history(context_id, limit?)` — recall a persisted conversation
  (this is the production consumer of the persistence layer).
- `a2a_orchestrate(capability, message, mode?)` — fan-out one task to every
  configured peer advertising a capability. Modes: `all` (every reply),
  `first` (first success), `best` (longest successful reply — a deliberately
  coarse heuristic; errors never win, and an all-error fan-out reports the
  failures instead of picking one). Blocking, at most 6 calls run at a time
  on daemon threads, each in the calling turn's context and with the peer's
  configured tenant. Modes `all` and `best` wait for every peer. Mode
  `first` returns at the first success: the worker that records it closes
  the fan-out gate under the gate's lock, so no queued call starts and no
  later reply is recorded (only its audit lines stay), and a task a late
  peer left open is sent `CancelTask`. `CancelTask` of fan-out members goes
  out on one daemon thread per member, off the tool's and the follower's
  path.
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
  `server.adapter`, so RPC handlers are unit-testable without HTTP. The
  socket listens with a backlog of 128 on IPv4 and IPv6 (the stdlib default
  of 5 drops connections under a burst, and the client retries after 1 s).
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
  counting in metrics). A task waiting for input is not orphaned: its question
  is the reply, and it stays queryable (bounded with the terminal ones).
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
- **Async tasks across a gateway restart** (`resume.py`): each admitted
  async task is recorded atomically (0600) in `a2a_inbound/<task id>.json`:
  ids, peer/owner/agent slug/tenant, the framed request as the agent read it
  (already `wrap_inbound`, file notes included), hop, created time, `resumes`.
  The record goes at every terminal transition (`TaskStore.on_terminal`:
  reply, CancelTask, orphan sweep, refusal), so a task cancelled after the
  stop suspended it is never resumed. The hook runs after the task's watchers
  resolve and is guarded (a failure is logged); a record that cannot be
  removed is rewritten in place as `done` (or, failing that, its id is kept in
  memory for the process lifetime), and restore drops a `done` record, one so
  remembered, or one whose task is terminal in the store without dispatching
  or failing it. Only a gateway stop suspends: at
  `disconnect()` while the runner drains, or when the drain interrupts the
  turn (outcome SUCCESS with no reply, or the expected cancel CANCELLED; a
  FAILURE outcome fails the task as outside a drain). A recorded task is then
  not failed: its Future resolves as `suspended` (never shown to a caller or
  audited as a state), its streams end, nothing is recorded or retired, and
  until `disconnect()` `chain.delivery_gate` answers BUSY for its chained
  results (kept for the resumed task). The waiter records the suspension
  only if the task is still live, under `_pending_lock` (the lock the
  terminal hook clears it under, retiring its chained calls on a thread of
  its own); the orphan sweep skips suspended tasks; and when the runner stops
  draining without a restart (restart-when-idle abandoned), the watchdog
  fails a task suspended for more than 120 s as interrupted. A disconnect without a drain (a
  platform reconcile, whose old turn may still run) fails the task with
  `[agent shutting down]` as before.
  `connect()` restores each record before `chain.retire_orphaned_outbound`
  (which therefore keeps the calls of restored tasks): same ids, WORKING,
  `resumes` written as 1 *before* the turn is dispatched through the same
  `_dispatch` path as a new task, the turn text being a fixed notice line
  followed by the stored framed request (the peer's text stays inside its
  delimiters, after the notice). Already resumed once, older than 24 h, or
  `resume_after_restart: false`, the gateway not ready, or its session
  running or queuing a turn (this adapter's guards or the runner's
  `_is_session_running`) -> FAILED with the interrupted text (the caller's
  single failure). Before dispatching, restore clears the gateway's own
  resume-pending flag of the session (`session_store.clear_resume_pending`),
  so the gateway's startup auto-resume does not run it a second time; it
  clears it too when it fails the task, except when the session runs a turn.
  Not handled: restore dispatches every resumable task at once, without
  pacing; and a resumed turn that finishes before the follower's background
  load of its records completes does not wait for its outstanding chained
  calls (the agent's turn would have to beat a local file scan). A
  symlinked `a2a_inbound` folder is not used; symlinked records are skipped
  and records are opened with `O_NOFOLLOW`. A malformed record, unsafe ids or a context that
  already has a live task -> renamed `*.bad`. Records and `*.bad` files older
  than 7 days go with the periodic file clean-up. Blocking tasks are never
  recorded and still fail at a restart.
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
  so `note_progress` finds no task for their context. The caller's follower
  writes the latest WORKING text of an async task it is subscribed to into the
  task's pending record (`progress`, cut at 500 chars, and `progress_at`), at
  most every 2 s, for tools that show the calls; it is never injected.
- **input-required:** the platform hint tells the agent to start a reply with
  `[INPUT_REQUIRED]` when it needs clarification; the adapter maps that to
  `TASK_STATE_INPUT_REQUIRED` with the question in `status.message`.
- **Push notifications:** config accepted inline in `message/send`
  (`configuration.taskPushNotificationConfig`) or via the create method
  (returns `configId` + `createdAt`). On terminal transition the callback
  receives a v1.0 `StreamResponse` (`statusUpdate`) payload, HMAC-SHA256
  signed (`X-A2A-Signature`, secret `A2A_PUSH_SECRET` falling back to the
  bearer token), with SSRF-guarded callback URLs. The POST runs on a daemon
  thread in the adapter's profile scope, so a slow callback does not hold
  the caller's reply or a stream's terminal events. The inbound record of
  an async task keeps the callback URL and config id, so a task resumed
  after a restart still pushes its outcome.
- **One terminal outcome:** the task store gives the outcome to whichever
  reaches it first. Recording a reply claims the task before its files are
  exported; a `CancelTask` on a claimed task is refused as not cancelable,
  and an outcome that finds the task already cancelled records the
  cancellation, not its own reply. An input-required outcome is not
  terminal and ends the claim. A file export that raises still ends the
  task: the reply is recorded without the files, with a note.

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
  (`A2A_RATE_LIMIT`/min). Read-only task queries (`GetTask`, `ListTasks`,
  `SubscribeToTask`, push-config get/list) count in a separate bucket with
  10 times that limit, so a caller that polls does not use up its sends.
- **Anti-loop:** per-context turn cap (`A2A_MAX_PINGPONG_TURNS`, default 5,
  hard max 20) rejects (v1.0 `TASK_STATE_REJECTED`) runaway agent↔agent
  ping-pong; `tasks/cancel` resets the counter for the task's context.
- **Audit log:** append-only `~/.hermes/a2a_audit.jsonl` for every exchange, rotated to
  `a2a_audit.jsonl.1` by the clean-up past 10 MB.

## State placement
Task store, turn tracker, and rate limiter are **adapter-instance** objects
(classes in `protocol.py`). The metrics counter bag stays a module singleton
because it is intentionally shared between the inbound adapter and the
outbound client tools (`/metrics` and `a2a_list` report both directions).

The gateway's plugin reload evicts the plugin's modules and executes them
again, while the connected adapter and its follower (objects of the old
modules) keep running. The registries both generations read (follower
contexts and followers, live adapters, the resume sets, the metrics) are
therefore created once per process through `process_state.survive_reload`,
in a holder outside the module prefix the loader evicts, keyed by the
package name so each profile's copy of the plugin keeps its own. After a
reload `register()` hands the new `PluginContext` to the running follower
and starts no second one. The code of the running follower and adapter is
replaced only by a gateway restart.

## Async results (`follower.py`)
`register(ctx)` stores each profile's `PluginContext` keyed by profile home
(`hermes_home_key`, read under the plugin manager's home scope); the adapter's
`connect()` starts that profile's follower in the adapter's own profile scope
and `disconnect()` stops it. One `PluginManager` per profile means one context
per home, and injection authority comes from that manager's home, so a
result is always injected with the context of the profile whose pending
record it is — never the process's launch profile. The follower runs one
daemon thread per followed task (`SubscribeToTask`, resubscribe with backoff,
GetTask fallback) plus one tick thread every 30 s: it rescans the pending
dir, checks for every record that its peer is still configured at the same
endpoint (a record whose peer left the config or moved is reported lost
without a request, even while its stream is alive), sends GetTask only for
records whose stream is down or silent for 60 s (up to 8 at a time, 10 s
each) and retries refused injections. The gateway refuses a local chat it has
closed, so a refusal is not final: `_refused` holds the result after 20 tries
(`_retry_at`, doubling up to 10 minutes) and the `on_session_open` hook
(`session_opened`) tries it at once when its chat is opened. `a2a_task_get`
from the calling session takes a refused result instead (`hand_over`), but not
a fan-out member's, whose group still delivers its one message. It is
set aside as `.failed` after 7 days, or after 20 tries for a call made serving
an inbound task, which must not stay open for days. A result held back because the
caller's turn still runs is retried on its own thread after 0.25 s,
doubling, until the tick interval, where the tick takes it over; a chained
call would otherwise wait for the next tick. A record past its peer's
`async_max_age` is claimed as lost; a result claimed before its delivery
is the one both logged and injected. Records are keyed by peer, RPC URL and
task id. A `returnImmediately` reply this side cannot follow (a malformed
status, or a pending record that cannot be written) is not left running:
the task is sent `CancelTask` when its id is usable and the tool says no
result will arrive.
Once per process run: `_deliver` checks and
updates an in-memory delivered set and deletes the record under one lock, and
stop takes the same lock, so stream + poll + reload cannot inject twice. A crash between an accepted
injection and the tombstone rename delivers the result again after restart.
An async `a2a_orchestrate` fan-out is a group: every member record carries
`group` (id, mode, capability, and every member as peer + RPC URL + task id,
or the inline result of a peer that failed at send time or answered at once).
All member records are written under the delivery lock before any is
followed. A member's terminal result is written into its own record file; the
group is then read back from the member files under the same lock and, once
complete, ONE combined message is injected and every member file becomes a
tombstone. A member tombstone of the group means already delivered (the rest
are retired silently); a missing member record counts as lost; a refused
injection counts an attempt on every member file. Nothing lives only in
memory, so a restart between members finishing still delivers once. Mode
`first` completes at the earliest completed member and sends a best-effort
`CancelTask` to the members still running.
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
  outside a running turn it resolves at once as before. A result file is accepted only when it
  lies inside the task's own context folder and passes the outbound guard, both judged on the
  opened file (its path read from the descriptor, as for `a2a_call(files=...)`): a hard-linked
  credential file or a directory swapped for a symlink is refused with a note naming the guard's
  category and audited, and the reply's other files are still exported. An accepted file is
  copied into `<context>/out/` and returned as a `files` artifact. Bare paths in an A2A reply stay text (`extract_local_files` is
  a no-op here).
- **Caller**: the blocking reply and the follower (poll, stream artifacts, final Task) verify the
  file parts with the receiver's checks and copy them into `<profile home>/a2a_files/<context_id>/`.
- **Clean-up**: files under the exchange root and `a2a_files/` whose later of mtime and ctime is
  older than 7 days, on adapter start
  and every 6 h from the follower tick. The same pass (`follower.cleanup_files`, in the profile's
  scope) removes delivered tombstones, inbound records and set-aside `*.failed` records older than
  7 days and `*.tmp` leftovers in `a2a_pending/` and `a2a_inbound/` older than a day, and rotates
  `a2a_audit.jsonl` to `.1` with `os.replace` past 10 MB (appenders open the file per line, so the
  next line starts a new file and a line already open lands whole in `.1`).

## Persistence (survives compaction)
A2A conversations are written to `~/.hermes/a2a_conversations/<context>.jsonl`,
outside the context-compaction pipeline — compaction and restarts can't lose
them (#11025 requirement). The `a2a_history` tool recalls them by context id.
A log not written for 30 days is cut by the clean-up to its owner line, or removed when it has
none: the owner line is what refuses another peer the context id (a gateway session may still
serve it), so it stays; the messages, and with them the retry check `logged_input`, go. A context
with an undelivered async call, a recorded inbound task or a task still running on a live adapter
is skipped, and a log whose owner cannot be read is left as it is. Appends and the clean-up hold
the log's `flock` exclusively and readers hold it shared (POSIX; on Windows there is no lock), so
a reader never sees a log half cut and takes its context for unowned. A writer that waited on a
log the clean-up removed opens the new one, and one clean-up runs at a time per profile.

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
  short "cancelled" note for a CANCELED result. A cancel that stops the turn
  also stops, with the registry's `kill_process` (output consumed, so no exit
  notice starts a turn; best effort per process), the task's background
  processes: those of its session absent from the set recorded at dispatch,
  which a blocking task gets only when it is first on its context.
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
├── chain.py         # async calls made while serving an async task
├── process_state.py # registries that survive a plugin reload
├── exchange.py      # same-host file exchange
├── ask.py           # side question on a running task (hermes/askTask)
├── resume.py        # async tasks resumed after a gateway restart
├── card_signature.py # Agent Card signing and verification
├── protocol.py      # Agent Card, JSON-RPC framing, task store, persistence
├── security.py      # auth/identity, injection filters, redaction, audit
├── DESIGN.md
└── README.md
```
