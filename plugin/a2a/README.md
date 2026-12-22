# A2A — Agent-to-Agent protocol for Hermes

Talk to other agents, and let other agents talk to you, over the open
[A2A protocol](https://a2a-protocol.org) **v1.0**. Works with any A2A-compliant
peer (another Hermes, LangChain, CrewAI, Google ADK, OpenClaw, …). Stdlib only —
no `a2a-sdk` dependency.

## Enable

```bash
hermes gateway setup      # pick A2A, or:
```

```yaml
# ~/.hermes/config.yaml
gateway:
  platforms:
    a2a:
      enabled: true
      extra:
        port: 9900

# peers you want to call (outbound):
a2a_agents:
  researcher:
    url: "http://localhost:9999"
    auth: { type: bearer, token: "sk-..." }
    timeout: 120
    capabilities: [web_search, research]
    async: false      # true: a2a_call returns a task id at once (see below)
    async_max_age: 86400  # seconds an async call waits for its result (default 24 h)
```

## Outbound — call other agents

The agent gets nine tools:

- `a2a_discover(url)` — what can this agent do?
- `a2a_call(agent, message, context_id?, wait?)` — send it a task, get the reply.
- `a2a_list()` — configured peers, saved conversations, metrics.
- `a2a_history(context_id)` — recall a saved A2A conversation.
- `a2a_orchestrate(capability, message, mode?)` — fan-out a task to every
  peer advertising a capability (`all` / `first` / `best`). A blocking
  fan-out in mode `first` returns at the first successful reply; later
  replies are discarded and a task a late peer left open is cancelled.
- `a2a_task_get(task_id, agent?)` — state, latest progress and (once
  finished) final text of a task on a peer.
- `a2a_task_cancel(task_id, agent?)` — cancel a task on a peer.
- `a2a_ask(task_id, question, agent?)` — ask a busy peer a quick question
  about its running task without interrupting it (Hermes peers only).
- `a2a_task_list()` — this profile's pending async calls.

### Async calls

A peer with `async: true` under `a2a_agents.<peer>`, or a call with
`wait: false`, does not hold the turn while the peer works: `a2a_call`
sends `SendMessage` with `configuration.returnImmediately: true` and returns
the task id and context id at once. `wait: true` forces a blocking call on an
async peer; `wait` always wins over the peer's `async` setting (default
`false`).

If the peer accepts an async call in a way this side cannot follow (a
malformed reply, or the pending record cannot be written), the tool says so,
no result will arrive, and the peer is asked to cancel the task. A reload of
the plugins in a running gateway keeps async calls working; the new code of
the follower and the adapter is used only after a gateway restart.

`a2a_orchestrate` takes the same `wait` argument. It runs async with
`wait: false`, or without `wait` when every matched peer has `async: true`,
under the same blocking fallbacks as `a2a_call` (the pending limit counts
every peer of the fan-out). It returns one line per peer (task id, or the
send error) and a group id at once; the results arrive later as ONE message
starting with `[A2A result] group=<id>`: in mode `all` and `best` once every
peer has finished (each peer's text framed as untrusted, `best` naming the
longest completed reply), in mode `first` at the first completed peer, the
others then being cancelled. `a2a_task_list` shows each member's group;
cancelling one member by hand shows it as cancelled in the combined result.

The combined message waits for every member (in mode `first`, until one
completes). A member that stays `working`, or reports a state outside the
known list (shown as `unknown`), holds it until its peer's `async_max_age`
(below) has passed and then counts as `lost`; a member whose peer cannot be
reached holds it for 24 hours and then counts as `lost`.
`a2a_task_cancel` on that member's task id releases the group once the peer
confirms the cancel (the member then counts as cancelled); an unreachable
peer cannot confirm it, so its member holds the group until the 24 hours
have passed. Each member's text in the combined message is cut
at 64 KB (65,536 characters), with a note saying how much was left out;
`a2a_task_get` with the member's task id returns its full reply. In mode
`first`, a peer that answers at once ends the fan-out inside the call: the
tool returns the combined result and cancels the others. A peer that
returns a task id still pending for an earlier call counts as not sent
(that task is left to the earlier call).

The result arrives later as a new message in the session that made the call:

```
[A2A result] peer=<name> task=<id> context=<ctx> state=<state>

<the peer's full reply>
```

`state` is `completed`, `failed`, `canceled`, `rejected`, `input-required`
(answer it with `a2a_call` and the same `context_id`) or `lost` (the peer no
longer knows the task, e.g. after a restart, or the call waited too long:
see `async_max_age` below). A `canceled` result with no
text says the task was cancelled and no result will follow. The reply is also
written to the conversation log, so `a2a_history` shows it.

On the serving side, if the agent moves a long command of a return-immediately
task to a background process that notifies it on exit, the answer it gives
meanwhile does not end the task: the task stays `working` with that answer as
its progress (`waiting for background process: ...`), and the agent's answer
after the process exits is the result. If no answer follows within 10 minutes
of the process ending, the task completes with the earlier answer.

On the serving side, `CancelTask` on a running return-immediately task stops
the agent's turn as `/stop` does: the gateway runner's interrupt first (the
agent thread's tool loop is hard-interrupted, the run invalidated and the
session slot freed), then the cancel of the session's handler task. Cancelling
the handler task alone would leave the agent thread running its tools. No
reply is delivered for the task afterwards. The cancel also stops the
background processes the task started (those of its session that were not
running when its turn started); processes of earlier tasks or other chats are
left alone. Not covered: processes a subagent handed back to the
conversation's session id, and processes that already exited but whose
systemd scope still needs stopping.

Delivery injects the message into the caller's session, which the plugin may
do only with this grant in the calling profile's `config.yaml` (the gateway
logs the plugin id at startup; `platforms/a2a` for the bundled plugin):

```yaml
plugins:
  entries:
    platforms/a2a:
      allow_gateway_injection: true
```

Each async call leaves `<profile home>/a2a_pending/<task id>.json` (peer
name, rpc URL, task and context ids, the caller's session key and origin;
never a token — auth is read from `a2a_agents` each time it is used). The
A2A platform adapter of that profile, while connected, follows each record
with a `SubscribeToTask` stream (resubscribing with backoff up to 30 s; after a
stream that stayed open 30 s the backoff starts again at 1 s) and a
`GetTask` every 30 s while that stream is down or has sent nothing (no event,
no keepalive) for 60 s; these polls run up to 8 at a time, each waiting at most
10 s. It picks up new records and delivers each result once. A result that
arrives while the calling session still runs a turn is tried again after
0.25 s, then at doubling intervals up to 30 s.
A record is deleted when the gateway accepts the injection. The gateway
refuses a chat it has closed, which it does some minutes after the last client
left it (`sessions.orphan_end_grace_s`, 300 s by default). A refused result is
retried every 30 s; after 20 refusals it is held: tried at growing intervals
(up to 10 minutes) and at once when its chat is opened again. In that chat
`a2a_task_get` returns it too, and then no message follows (except for a
fan-out member: the group's combined message still comes). A result refused
for 7 days is kept as `<task id>.json.failed`, and so is, after 20 refusals,
the result of a chained call (no person opens that session).

A call still without a result `async_max_age` seconds after it was made
(`a2a_agents.<peer>.async_max_age`; 86400, i.e. 24 hours, when unset or for a
peer no longer configured) is given up: its result is delivered once as `lost`
with a note saying how long it waited and that the peer was asked to cancel
the task, and the peer gets a best-effort `CancelTask`. The age counts from
the record's creation, so a gateway restart does not reset it. A fan-out
member given up this way counts as `lost` in its group, which then completes
by its mode's usual rule.

#### Checking on and cancelling async calls

`a2a_task_get(task_id)` asks the peer (`GetTask`) for the task's state; while
it runs, the answer carries the peer's latest progress message (see "Task
progress" below), and once it is finished, its final text. The result of a
pending call still arrives as an `[A2A result]` message as well.
`a2a_task_cancel(task_id)` sends `CancelTask`; once the peer confirms
`canceled`, no `[A2A result]` message follows for that call (the tool's own
answer already says so). If the peer refuses (the task had already
finished), the result is delivered as usual. `a2a_task_list()` lists this
profile's pending records: peer, task id, context id, age in seconds and the
last state seen (from `a2a_call` or `a2a_task_get`).

Both task tools find the peer, its RPC URL and auth from this profile's
pending record of `task_id`; for any other task (a blocking call, another
profile's, or one already delivered) pass `agent` (the configured peer name or
URL). None of the three sends a message, so none moves the peer's anti-loop
turn counter (a cancel, like any `CancelTask`, resets it on the peer).

#### Side questions

`a2a_ask(task_id, question)` asks the peer a quick question about a task it is
still running ("how far are you?", "what have you found so far?"). The peer
answers it the way `/btw` does: one model call on a snapshot of the task's
conversation (the running turn's own steps when its agent is live), with no
tools, while the task keeps running untouched. It is not a message: the
peer's anti-loop counter and conversation log do not move. The peer answers
within 60 s or returns an error; a task that has finished gets
`task not running (state: ...)`. The tool finds the peer like `a2a_task_get`.

It uses `hermes/askTask`, a **Hermes extension** to A2A JSON-RPC (params
`taskId`, `question`; result `{answer}`). Peers that are not Hermes answer
"method not found", which the tool reports as unsupported.

`a2a_call` runs blocking instead, and says so in its result, when the A2A
platform is not connected in this process for the calling profile (e.g. the
CLI), when `allow_gateway_injection` is not granted, when the call has no
session to deliver to, when its session cannot be woken later, or when the
profile already follows 50 pending async tasks. A peer that finishes at once
has its reply returned directly, with no pending record.

Chained calls (A -> B -> C): a turn serving an inbound **async** task may call
another peer async. The task then stays working: B's reply is shown to A as
progress (`waiting for peers: ...`), C's result arrives in B's session as a new
turn, and the reply of the turn after the last outstanding result completes
A's task. Results arrive one turn at a time, and a result counts as outstanding
until its turn has ended. If that turn fails or ends without a reply and B's
task waits for nothing else, A's task fails
(`[the agent did not produce a reply after its peer's result arrived]`). If the
calling peer is no longer authorized for injected turns when a result arrives
(removed from `A2A_ALLOWED_USERS` meanwhile), the result is not delivered, the
called peer gets CancelTask if it is still working, and A's task fails with that
cause. Cancelling B's task, or B's task ending otherwise (also a restart that
does not resume it),
cancels its outstanding calls at their peers and delivers nothing. Such a call
runs blocking, with a note saying why, when the inbound task is blocking, when
the calling peer is not authorized for that later turn (add its name to
`A2A_ALLOWED_USERS`, or use `A2A_ALLOW_ALL_USERS`, `GATEWAY_ALLOWED_USERS` or
pairing: the adapter's own bearer-token grant does not cover injected turns),
or when the task is already 3 async hops deep (message metadata
`hermes.a2a.hop`). `a2a_orchestrate` inside an A2A task runs blocking.

### Files (same host only)

`a2a_call` takes `files: [paths]` (at most 10 files of 100 MB). Each file is copied
into `<root>/a2a_exchange/<context_id>/`, where `<root>` is the Hermes root home
shared by every profile (`~/.hermes`), and sent as a `file://` part with its size and sha256. The
peer must be on this host: a non-loopback peer URL (or an Agent Card pointing the RPC off-host) is
refused with "file transfer to remote peers is not supported" and nothing is sent. A path whose
last component is a symlink is refused, and so is an unsafe context id, before anything is
written. Protected files are refused too, judged on the file's real path, and one refused file
refuses the whole call: Hermes credential stores and `.env` files anywhere, the paths the gateway
never delivers as media (`/etc`, `~/.ssh`, `config.yaml`, `state.db`...), any file in a Hermes home
outside its work areas (`workspace/`, `home/`, `cache/`, `a2a_files/`, `a2a_exchange/` and the
legacy `*_cache/` folders; so no `SOUL.md`, `memories/`, `skills/` or logs), and any file with more
than one hard link. Each refusal is written to `a2a_audit.jsonl`. An agent with the terminal tool
can still copy a secret to an allowed place and send the copy: the guard stops direct sending and
symlink or hard-link disguises only. Staged copies are removed when the send is refused.

The receiving agent gets each file copied into its own document cache (`cache/documents/`) and
the path in the task text. It returns files by writing them into the context folder named in the
task and adding a line `[A2A_FILE] <path>` to its final reply, or by sending them as attachments
(`MEDIA:` tags). Only files inside that context folder are returned; anything else (another
context, `~/.hermes/.env`, any other path) is refused with a `[file refused: ...]` note. The caller
verifies each returned file and copies it into `<profile home>/a2a_files/<context_id>/`; the reply
lists `[file received: <path>]`. Exchange and received files older than 7 days are deleted on
adapter start and every 6 hours. The same clean-up removes set-aside async results (`*.failed`) and
tombstones older than 7 days and `*.tmp` leftovers of interrupted writes older than a day, renames
`a2a_audit.jsonl` to `a2a_audit.jsonl.1` once it is larger than 10 MB, and cuts a conversation log
not written for 30 days to its owner line (removes it when it has none), unless its context still
has a pending or running task.

## Inbound — be callable

When the `a2a` platform is enabled, Hermes serves a v1.0 Agent Card at
`http://<host>:<port>/.well-known/agent-card.json` (the legacy
`/.well-known/agent.json` path is also answered for pre-1.0 clients) and
accepts JSON-RPC
`message/send`, `message/stream` (SSE), `tasks/get|list|cancel|subscribe`,
and push notification configs (inline or via
`tasks/pushNotificationConfig/create`). Incoming tasks are injected into your
**live** agent session — the same agent that's talking to you, with full
memory — and the reply is returned over A2A. Completed tasks stay queryable
via `tasks/get`. A push notification is sent in the background, so a slow
callback URL does not delay the reply, and an async task resumed after a
gateway restart keeps its push config.

A caller that does not want to hold the request open sends
`SendMessage` with `configuration.returnImmediately: true` (the older
`configuration.blocking: false` means the same). The answer is the task in
`TASK_STATE_WORKING` (task id + context id) at once; the turn runs as usual
and the task completes whenever the agent replies — `A2A_REPLY_TIMEOUT` does
not apply to it. Read the result with `GetTask` or wait for it with
`SubscribeToTask`, which keeps the stream open (with keepalives) until the
task is terminal. While such a task runs, any new message to its context is
answered at once with `TASK_STATE_REJECTED` and the text `context busy: ...`
(which points the caller to `a2a_task_get` and `a2a_task_cancel`); start a new
context or wait for the task.

A gateway restart does not fail a running return-immediately task. The task is
recorded in `<profile home>/a2a_inbound/` while it runs; when the gateway
stops, its `SubscribeToTask` streams end without a result and it stays
`TASK_STATE_WORKING` (a task cancelled meanwhile stays cancelled and is not
resumed; a disconnect that is not a gateway stop fails it as before). At the next start it is back under the same task id and
context id, and the agent gets one new turn in the same session: a notice that
the gateway restarted (it is told to check what it already did before
repeating any action) followed by the original request. That turn's reply
completes the task as usual, so a caller polling `GetTask` sees one result. A
task is resumed only once: if the gateway restarts again before it finishes,
or it is older than 24 hours, it fails with `[interrupted: the agent's gateway
restarted before the task finished; the work did not complete]`. Blocking
tasks still fail at a restart. Set
`plugins.entries.platforms/a2a.resume_after_restart: false` to fail every
running task at a restart as before.

**Task progress.** While a task runs, each interim message the agent writes
during its turn (the text it says before calling tools) becomes the task's
latest status message, in state `TASK_STATE_WORKING`: `GetTask` returns it in
`status.message`, and every open `SubscribeToTask` (or streaming
`SendStreamingMessage`) receives it as a non-terminal `statusUpdate`; the
stream stays open until the task is terminal. The text is redacted like any
reply and capped at 2000 characters. Approval prompts, busy acknowledgements,
tool-progress lines and plugin or system messages never become progress.
The caller's pending record of an async call holds the latest one (`progress`,
500 characters, renewed at most every 2 seconds), so a tool that shows the
calls can show what the peer is doing.

## Security

- **No token ⇒ localhost only.** The server binds `127.0.0.1` and refuses to
  widen unless you configure a token *and* set `A2A_HOST`.
  Without a token it also refuses browser-originated POSTs (`Origin`,
  cross-site `Sec-Fetch-Site`, a missing or non-JSON `Content-Type`).
- **No token ⇒ loopback `Host` only.** Every route refuses a `Host` that is
  not a loopback name (`localhost`, `127.x.x.x`, `[::1]`) or the
  `A2A_PUBLIC_URL` host, so a DNS-rebound page cannot reach it. Only set
  `A2A_PUBLIC_URL` to a name you control.
- **Per-peer tokens**: `A2A_PEER_TOKENS="alice:tok1,bob:tok2"` gives each
  remote agent its own credential; that authenticated name (never anything
  in the request body) drives rate limiting, trust, and audit, and owns its
  tasks and contexts: other peers cannot read, list, cancel, subscribe to or
  continue them. Shared-token and localhost callers share one pool.
  Conversations logged before this ownership existed, or while no named
  peers were configured, have no owner: once named tokens are configured,
  the first caller to send to one claims it, a shared-token caller included.
- Inbound text — including `/`-prefixed text — is run through
  prompt-injection filters and framed as untrusted peer input; remote peers
  cannot invoke operator slash commands, and `@` context references in their
  text stay literal (nothing from this host is attached for them).
- Outbound text is scrubbed of credential-shaped strings.
- **Peer Agent Card signatures** (A2A v1.0 §8.4). A peer's card — its endpoints
  and skills — is attacker-controlled until its signature is checked against a
  key you trust. Configure `A2A_TRUSTED_SIGNERS` (a JWKS) and a card whose
  signature does not verify against one of those keys is refused by
  `a2a_discover` / `a2a_call`, so a card forged under a legitimate `kid` can no
  longer steer a call. Inert until configured. An attacker who controls the
  card can instead drop its signature, so set `A2A_REQUIRE_CARD_SIGNATURE` to
  also reject unsigned or unfetchable peer cards. Calls keep a fetched card for
  5 minutes (a failed fetch for 30 s) per peer URL and token, and check its
  signature again on every call; `a2a_discover` always fetches it fresh.
- Push callbacks are SSRF-guarded and HMAC-SHA256 signed (`X-A2A-Signature`).
- Every exchange is logged to `~/.hermes/a2a_audit.jsonl` (past 10 MB the clean-up moves it to
  `a2a_audit.jsonl.1`, replacing the previous one).
  Each line has `ts`, `direction`, `peer`, `task_id` and `summary`, plus, when known: `event`
  (`request`, `outcome`, `reply`, `refused`), `message_id`, `mode` (`blocking` or `async`), `state`,
  `context_id`, `agent` (the addressed agent's slug), `rpc_id`, `session` (on the caller's `request`
  line: the id of the chat the call was made from) and `turn` (on the serving side: `<turn of the
  context>/<limit>`). The caller's `outcome` line carries
  the request's JSON-RPC id (`rpc_id`, the `task_id` of its `request` line) and the peer's task id and state.
- Conversations persist to `~/.hermes/a2a_conversations/` — they survive context
  compaction and restarts (`a2a_history` recalls them). A log idle for 30 days loses its messages;
  its owner line stays, so the context remains its peer's.

## Env vars

| Var | Default | Meaning |
|---|---|---|
| `A2A_PEER_TOKENS` | _(unset)_ | Per-peer credentials `name:token,…` (preferred). |
| `A2A_BEARER_TOKEN` | _(unset)_ | Shared token; identity falls back to caller IP. |
| `A2A_HOST` | `127.0.0.1` | Bind host. Only widens with a token set. |
| `A2A_PORT` | `9900` | Inbound port. |
| `A2A_AGENT_NAME` | hostname-derived | Name on the Agent Card. |
| `A2A_PUBLIC_URL` | _(unset)_ | Routable URL advertised on the card (reverse proxies). |
| `A2A_TRUSTED_PEERS` | _(unset)_ | Allow-list of authenticated identities. Required for a non-loopback bind (with a token set) unless `A2A_ALLOW_ALL_USERS=true`; otherwise dispatch is refused. |
| `A2A_ALLOW_ALL_USERS` | `false` | Allow any authed peer (dev only). |
| `A2A_RATE_LIMIT` | `60` | Requests/minute per identity; read-only task queries (`GetTask`, `ListTasks`, `SubscribeToTask`, push-config get/list) count in a separate bucket with 10x this limit. |
| `A2A_MAX_PINGPONG_TURNS` | `5` | Anti-loop turn cap per context (max 20). |
| `A2A_REPLY_TIMEOUT` | `300` | Seconds to wait for the agent's reply; the orphan sweep never fails a task before this window (floor 300s) or while a request still waits on it. |
| `A2A_TRUSTED_SIGNERS` | _(unset)_ | JWKS (inline JSON or a path) of public keys that may sign a peer's Agent Card. When set, a card whose signature does not verify against one of these keys is refused. |
| `A2A_REQUIRE_CARD_SIGNATURE` | `false` | Also refuse any peer card that is not signed by a trusted signer. |
| `A2A_PUSH_SECRET` | bearer token | HMAC secret for push signing. |
| `A2A_ADVERTISED_TOOLSETS` | all registered | Restrict skills on the Agent Card. |

See `DESIGN.md` for architecture and the requirement-tracing table.
