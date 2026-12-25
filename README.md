# hermes-a2a-async

An extended version of Hermes Agent's bundled A2A (agent-to-agent) plugin. It is installed as a per-profile
override and leaves the Hermes core untouched.

> **Not an official Nous Research project.** This is an independent, experimental modification of the A2A plugin
> that ships with [Hermes Agent](https://github.com/NousResearch/hermes-agent). Nous Research did not write,
> review or endorse the changes. The files under `plugin/a2a/` keep the original manifest, including its author
> and version fields, so that the patches apply cleanly to the upstream tree.

## Why

The A2A plugin bundled with Hermes Agent makes every call a blocking one. Three limits followed from that:

- **The caller is unusable while the peer works.** `a2a_call` returns only when the peer has answered, so the
  calling agent cannot talk to its user, or do anything else, for the whole duration of the task.
- **Long tasks hit a timeout.** The caller waits 120 s by default and the receiving side keeps a reply window of
  300 s (`A2A_REPLY_TIMEOUT`). Both can be raised, but a task that outlives them is reported as failed while the
  peer is still working, and the result is lost.
- **Files cannot be passed.** The bundled plugin has no file transfer, and a request is capped at 1 MB.

On a host with several agent profiles, the practical answer was to send long work through the Kanban board
instead. That frees the chat, but every card waits for the dispatcher and starts a new worker process with no
memory of the conversation.

This project keeps A2A as the single channel between agents and removes the three limits: calls can be
asynchronous, a task has no reply window, and files of up to 100 MB can be exchanged between agents on the
same host.

## What it adds

| Capability | How it works |
|---|---|
| **Async calls**: the caller's turn ends at once and the result arrives later as a new message in the same chat, as with Kanban. | `a2a_call` with `wait=false`, or `async: true` on the peer in `a2a_agents`. The peer answers `SendMessage` with `returnImmediately` and the task id in `WORKING`. A per-profile follower keeps a `SubscribeToTask` stream open, polls `GetTask` every 30 s when the stream is silent or gone, and injects the result with `ctx.inject_message`. Pending tasks are saved in `<profile home>/a2a_pending/` and survive a gateway restart and a plugin reload. A task with no result after `async_max_age` (per peer in `a2a_agents`, default 24 hours) is delivered as lost and the peer is asked to cancel it. Delivered results are kept for 7 days as `*.delivered.json`. |
| **Long tasks** | An async task has no reply window. If the agent moves a long command to a background process, the task stays open until the process-completion turn replies. A safety net closes it 10 minutes after the processes have ended. |
| **Closed chats** | The gateway closes a chat 5 minutes after its last viewer left (`sessions.orphan_end_grace_s`) and then refuses the result. It is held for up to 7 days and delivered when the chat is opened again; `a2a_task_get` returns it too. |
| **Status and progress** | `a2a_task_get`, `a2a_task_list`. The agent's interim text becomes the task's progress. |
| **Cancel** | `a2a_task_cancel` stops the running turn the same way `/stop` does, and the background processes the task's turns started. Command replies no longer complete a task. |
| **Chained calls** | An agent serving an async task may call another peer async (A calls B, B calls C). B's task stays open until C's result has reached B's session and B has answered. At most 3 hops; deeper calls run blocking. B's gateway must authorise the caller (`A2A_ALLOWED_USERS` or equivalent), otherwise the call runs blocking and says why. |
| **Resume after a restart** | An async task interrupted by a gateway stop is recorded in `<profile home>/a2a_inbound/` and run again once at the next start, with a notice. It fails as interrupted when already resumed once, older than 24 hours, or with `resume_after_restart: false` on the plugin entry. |
| **Async fan-out** | `a2a_orchestrate` with `wait=false`, or when every matched peer is async, sends to all peers at once and delivers one combined result (modes `all`, `first`, `best`). Mode `first` cancels the others once one has succeeded; the blocking fan-out in mode `first` also returns at the first success. |
| **Side question** | `a2a_ask` asks a busy agent about its running task without disturbing it. It uses the Hermes extension method `hermes/askTask`, built on core's `/btw` side-question engine, and the question carries the task's own request and progress. |
| **Files (same host only)** | `a2a_call(files=[...])`. Files are copied into `<root>/a2a_exchange/<context>/` after a check of each path (regular file, last component not a symlink, at most 10 files of 100 MB); the receiver checks path, symlinks, size and sha256. A guard refuses protected files before anything is copied: credential stores (`.env`, `auth.json`, `config.yaml`, `~/.ssh`, `~/.netrc` and the like, in the user's home and in every Hermes home), system paths, files with more than one hard link, and everything inside a Hermes home except its work areas (`workspace/`, `home/`, `cache/`, `a2a_files/`, `a2a_exchange/` and the media cache folders), so `SOUL.md`, memories, skills, logs and config backups cannot be sent. The decision is made on the opened file, one protected file refuses the whole call, and every refusal is written to `a2a_audit.jsonl`. The guard cannot be switched off. The peer returns files with `[A2A_FILE] <path>` from the task's own context folder; returned files pass the same guard. They arrive in `<caller home>/a2a_files/<context>/`. File transfer with remote peers is refused. Exchange files are cleaned up after 7 days. The same clean-up rotates `a2a_audit.jsonl` at 10 MB (one older file is kept as `a2a_audit.jsonl.1`) and cuts conversation logs idle for 30 days to their owner line. |
| **Live view** | An **A2A** page in the Hermes Webapp and Desktop app shows the calls between agents as they happen: a map of the agents you can arrange, the calls grouped by conversation, the detail of each call, and a notification when one needs you. Read-only, refreshed every 2 seconds. Installed with `scripts/a2a_override.sh install --monitor app`. See "Live view" below. |
| **Safety** | Peer text injected into a session is framed as untrusted and its delimiters are neutralised, also in variant spellings. Peer-chosen states and ids are shown only as known states and safe labels. An async call made from a session that cannot be woken later runs blocking, and so does a fan-out made from inside an A2A task. Returned files can only come from the task's own folder. Remote peers can send no files. |

Full design: `plugin/a2a/README.md` and `plugin/a2a/DESIGN.md`.

## Live view

The **A2A** page in the sidebar of the Hermes Webapp and of the Desktop app shows who is calling whom right
now. The picture is the page with sample data.

![The A2A page with sample data: summary, agent map, agent list, calls and the detail of one call](docs/a2a-page.png)

- **Summary**: calls, calls open now, problems, questions waiting for an answer and the usual (median) duration
  in the chosen window (1 hour, 24 hours, 7 days); refused files and calls with an unknown outcome when there
  are any.
- **Dot to the right of the A2A entry** of the sidebar (on its icon when the sidebar is folded), visible from
  every page of the app: blinking red while a call runs, steady green when the calls that ended since you last
  opened the A2A page went well, blinking yellow when one of them went wrong. Opening the A2A page clears green
  and yellow.
- **Agent map**: one circle per agent and one arrow per pair, labelled with its number of calls. An arrow is
  dashed and moving while a call on it is open, and red when its last call was a problem. Drag an agent, or use
  the arrow keys, to place it where you want; the places are kept on that device until "Reset layout". Clicking
  an agent shows only its calls. Beside the map, a list gives each agent's calls, problems and usual duration.
- **Calls**: grouped by conversation, with the turn reached and the limit ("turn 6 of 15"), or one by one. Open
  calls come first, with their running time and what the agent is doing. A standing opening of a request
  ("Consent: …", "Read-only, change nothing") is shown as a small tag. A search box looks at the agents, the
  request, the state and the ids. `*` marks a call resumed after a gateway restart.
- **Detail**: the answer, the request and the events of the selected call, refreshed every 5 seconds while it is
  still running. It opens beside the list, over it when the page is narrow, and as a full screen on a phone.
  **Open chat** goes to the chat the call was made from; a result that waits for that chat is delivered then.
- **Notifications**: while the app is open, one message per call when a result could not be delivered for 2
  minutes or a question has waited 5 minutes: from the system while you are away from Hermes (Settings,
  Notifications, "Plugin notifications" switches them off), in the app otherwise.

A question of the called agent (`input-required`) is not a problem: it is amber until the caller calls again in
the same conversation, then neutral.

The page only reads the audit logs and the async records; it changes nothing and cannot cancel a call. Install
it on the Hermes host:

```bash
scripts/a2a_override.sh install --monitor app
systemctl --user restart hermes-gateway.service    # the gateway loads the page's data only at start
```

Then reload the Webapp or the Desktop app. More under "Live view: details".

### On a Mac or another computer

When the Desktop app runs on another computer and connects to the Hermes host, only the page is missing there.
Install it from the app, with no terminal:

1. **Capabilities → Plugins → Install from Git**, and paste this address:

   ```
   https://github.com/AndreaB321/hermes-a2a-async/tree/main/monitor/a2a-monitor/desktop
   ```

2. Press **Install**. The entry **A2A** appears in the sidebar.

To update the page, do the same with **Force reinstall** on (under **Advanced**). To remove it, use the trash
button beside `a2a-monitor` in **Capabilities → Plugins**.

The address must end in `/monitor/a2a-monitor/desktop`. Do not use `plugin/a2a` there: that is the plugin of the
Hermes host, and the app would install a second copy of it on the host, beside the one of `a2a_override.sh`.

## How it works

The parts involved in an async call between two agents on the same host. Solid arrows are requests, dotted
arrows are what comes back.

```mermaid
flowchart LR
    user([User])

    subgraph caller["Gateway of the calling agent (A)"]
        direction TB
        chat["Chat session of A"]
        tools["Tools: a2a_call, a2a_orchestrate,<br/>a2a_task_get / list / cancel, a2a_ask"]
        guard["File guard"]
        pending[("a2a_pending/<br/>tasks waiting for a result")]
        follower["Result follower"]
    end

    exchange[("a2a_exchange/<br/>files in transit, same host only")]

    subgraph peer["Gateway of the peer agent (B)"]
        direction TB
        adapter["A2A adapter (HTTP endpoint)"]
        store[("Task store")]
        inbound[("a2a_inbound/<br/>tasks to resume after a restart")]
        session["Session of B: the agent's turns"]
        procs["Background processes of the task"]
    end

    user --> chat
    chat --> tools
    tools -- "SendMessage, returnImmediately" --> adapter
    tools --> guard
    guard -- "copies allowed files" --> exchange
    exchange --> adapter
    tools -- "saves the task id" --> pending
    adapter --> store
    adapter --> inbound
    adapter -- "request as a message" --> session
    session --> procs
    session -. "final reply" .-> adapter
    follower -- "SubscribeToTask stream,<br/>GetTask every 30 s" --> adapter
    adapter -. "state, progress, result" .-> follower
    pending --- follower
    follower -. "injects [A2A result]<br/>as a new message" .-> chat
```

Both gateways also write one line per event to `a2a_audit.jsonl` in their profile home; `scripts/a2a_tasks.py`
reads those files and `a2a_pending/` of every profile to show all tasks in one table, and the live view shows
the same data inside Hermes.

The same call over time, with the optional second hop of a chained call:

```mermaid
sequenceDiagram
    actor U as User
    participant A as Agent A (caller)
    participant F as Result follower of A
    participant B as Agent B (peer)
    participant C as Agent C (optional)

    U->>A: request
    A->>B: SendMessage (returnImmediately)
    B-->>A: task id, state WORKING
    A-->>U: "in progress", the turn ends
    Note over U,A: the chat with A is free again
    F->>B: SubscribeToTask (stream), GetTask every 30 s

    opt chained call, at most 3 hops
        B->>C: SendMessage (returnImmediately)
        Note over B: the task of B stays open
        C-->>B: result, injected into the session of B
    end

    B-->>F: state COMPLETED and the result
    F->>A: injects "[A2A result]" as a new message
    A-->>U: reports the result
```

What changes this path:

- **Cancel.** `a2a_task_cancel` from A stops the running turn of B and the background processes that task
  started. The task ends as canceled.
- **Gateway restart on B.** The task was recorded in `a2a_inbound/` when it started, so B runs it again once
  at the next start. The follower of A reads `a2a_pending/` again after its own restart and keeps waiting.
- **Fan-out.** `a2a_orchestrate` does the first steps towards several peers at once and the follower
  delivers one combined result.
- **Blocking call.** With `wait=true` there is no follower: A waits for the reply of B inside the same turn.

## Kanban and A2A compared

The same kind of request (a read-only status check, delegated by a caller agent to a peer agent on the same
host) was run three times on the same morning: through a Kanban card, through a blocking A2A call and through
an async A2A call. One run each, so the figures show the shape of each path and are not a benchmark.

![Timeline of the three runs](docs/timeline.svg)

| | Kanban card | A2A, blocking | A2A, async |
|---|---|---|---|
| Request to final answer | 142 s | 67 s | 68 s |
| Chat with the caller is free after | 11 s | 67 s | 12 s |
| Wait before the peer starts | 47 s (dispatcher interval of 60 s) | under 1 s | under 1 s |
| Peer working time | 71 s | 47 s | 48 s |
| From the peer's result to the caller's wake-up | 3 s | not needed | 17 ms |
| Caller turns | 2 | 1 | 2 |
| Caller model calls | 4 | 3 | 4 |
| Where the peer works | new worker process, no memory of the conversation | its live gateway session | its live gateway session |
| Record left behind | card with events, outcome and summary | audit lines and the saved conversation | audit lines, the saved conversation and a delivery record |
| On failure | the board's retry limit applies | the caller gets the error, no automatic retry | the caller gets the error, no automatic retry |

In the blocking run the peer's working time is drawn in a different colour: the caller cannot be used during
that time, so two agents are occupied by one request. The async call gives the chat back as early as Kanban
does, without the dispatcher queue. The difference in peer working time (71 s against 47 to 48 s) comes from
requests that were worded differently and from single runs; it is not evidence that the peer works faster
over A2A.

## Compatibility and plans

- **Tested with** hermes-agent `722ffa4bc4` (the commit in `BASE_COMMIT`, 2026-12-21). Earlier versions of the series were tested on `8a257b680e`, `7e0c21cc20`, `19ff1bea80`, `28e99c8c`, `9c2fd4d5c0`, `1ff481fcaa` and `c69bcd99e2` (tests only). Other
  versions are not covered.
- **It replaces the bundled plugin** in every profile where it is installed, and it calls two private functions
  of the Hermes gateway for the side question (`a2a_ask`). Hermes Agent changes quickly, so check after every
  update (see "After every `hermes update`").
- **Experimental.** It has been used on one host. Read the known limits in `STATUS.md` before relying on it.
- **Speed.** The peer's Agent Card is kept for 5 minutes instead of being fetched before every call, status queries (`GetTask`, `ListTasks`, `SubscribeToTask`) have their own request limit of 10 times `A2A_RATE_LIMIT`, and the server listens with a backlog of 128.
- **Upstream.** The author intends to submit these changes to Nous Research for inclusion in the bundled A2A
  plugin of Hermes Agent. `patches/` holds them as commits on top of `BASE_COMMIT`, with their tests, for that
  purpose. If they are accepted, this override is no longer needed.

## Layout

| Path | What it is |
|---|---|
| `plugin/a2a/` | The plugin, a drop-in replacement for `hermes-agent/plugins/platforms/a2a/`. |
| `tests/` | The new and changed tests. They run inside a Hermes checkout (see below). |
| `patches/` | The same change as `git format-patch` commits against `BASE_COMMIT`, ready for an upstream PR. |
| `BASE_COMMIT` | The hermes-agent commit the plugin was built and tested on. |
| `scripts/a2a_override.sh` | Installs, removes and reports on the override. |
| `scripts/a2a_tasks.py` | The task view: one row per A2A task, read from the audit logs and records. |
| `scripts/a2a_weekly_check.sh` | Checks the override against the installed Hermes and sends a message on a problem (with a systemd timer). |
| `monitor/a2a-monitor/` | The live A2A view: the data package and the page for the Webapp and the Desktop app. |
| `monitor/tests/` | The tests of the data package, and of the page (`page/`, with Node). |
| `docs/` | The chart and the screenshot used in this README. |

## Install

Clone the repository on the host that runs Hermes Agent, as the user that owns `~/.hermes`. Keep the clone:
`status`, later updates and `remove` are run from it.

```bash
git clone https://github.com/AndreaB321/hermes-a2a-async.git
cd hermes-a2a-async
```

Then install the override and restart the gateway:

```bash
scripts/a2a_override.sh install      # first install: copies plugin/a2a into <home>/plugins/platforms/a2a of every
                                     # Hermes home and adds platforms/a2a to each profile's plugins.enabled
systemctl --user restart hermes-gateway.service
scripts/a2a_override.sh status       # installed revision per home, and upstream drift of the bundled plugin
```

When `install` or `remove` edits a `config.yaml`, it keeps the previous file as
`config.yaml.a2a-override.bak` (`config.yaml.a2a-monitor.bak` for the monitor's entry). A config it cannot edit
safely is left unchanged, with a warning. `bash scripts/test_a2a_override.sh` tests the script against
temporary roots.

`install` can also set up the [live view](#live-view). Its files go in the root home only, and `a2a-monitor` is
enabled in every home:

```bash
scripts/a2a_override.sh install --monitor app    # data package in <root>/plugins/a2a-monitor (enabled in every home's config) and the page in <root>/desktop-plugins/a2a-monitor
scripts/a2a_override.sh install --monitor page   # only the page, for a Desktop app on another computer
scripts/a2a_override.sh install --monitor none   # no live view
```

Without `--monitor`, `install` updates the monitor pieces it installed before. If there are none and it runs on
a terminal, it asks once: `1) app: data and page for the Webapp and the Desktop app on this machine`,
`2) page only: for a Desktop app on another computer`, `3) none` (the default on an empty answer). Run without
a terminal, it installs no monitor and prints the option to add it. With `--monitor app|page` and no override
installed anywhere yet, the override is left out unless `--all` or `--profile` is also given, so the monitor can
be installed on its own.

Once the override is installed somewhere, `install` only updates the homes that already have it. A profile
created later is left alone and listed as `skipped`. To add it:

```bash
scripts/a2a_override.sh install --profile NAME    # one profile ("default" is the root home); can be repeated
scripts/a2a_override.sh install --all             # every Hermes home
```

To update an existing installation to the latest version of this repository:

```bash
git pull
scripts/a2a_override.sh install
systemctl --user restart hermes-gateway.service
```

Async results need, in every profile that **calls** peers:

```yaml
plugins:
  entries:
    platforms/a2a:
      allow_gateway_injection: true
```

Without this setting, `a2a_call` falls back to blocking and says so.

To make a peer asynchronous by default:

```yaml
a2a_agents:
  peer-agent:
    async: true
```

## Instructions for the calling agent

The tools describe the mechanism themselves: the description of `a2a_call` says that an async call returns a
task id at once, the reply to the call says that the result will arrive as a message starting with
`[A2A result]` and asks for no provisional answer before it, and that message says it was written by another agent. The mode comes from the peer's `async`
setting, so the agent does not choose it.

What the tools cannot know belongs in the agent's instruction file (`SOUL.md`):

- After an async call, tell the user in one line that the request is in progress and end the turn. Report the
  result when the `[A2A result]` message arrives. Do not send the task again and do not poll.
- No provisional answer, hypothesis or list of what was asked before the result: the user would get two answers
  that can contradict each other. State this as an exception if the file also has a rule that asks for complete
  final messages, because that rule otherwise wins.
- Pass `wait=true` when the next step needs the answer within the same turn, or when the user is waiting for a
  short confirmation.
- One task at a time per conversation with each peer.
- What a request must contain, since the peer sees only the message: the goal, the exact objects involved, the
  constraints and what the result must contain.

A change to `SOUL.md` reaches new conversations only. A conversation that is already open keeps the
instructions it started with, until `hermes sessions refresh-prompts` is run.

## Remove

```bash
scripts/a2a_override.sh remove && systemctl --user restart hermes-gateway.service
```

`remove` deletes the installed copy and also removes `platforms/a2a` from `plugins.enabled` in that home's `config.yaml` (the original is kept as `config.yaml.a2a-override.bak`).
It also removes the monitor pieces it installed and `a2a-monitor` from `plugins.enabled` in every home; a page folder
that is not ours, including one managed by the Desktop app, is left alone.

## After every `hermes update`

Run `scripts/a2a_override.sh status` (`status` is the default command). The last line reports the changes to the
bundled plugin since `BASE_COMMIT`:

- `none`: the override still applies.
- a list of changed files, or `unknown (base commit not found ...)`: rebase the patches onto the new
  hermes-agent, run the tests, sync `plugin/a2a` and reinstall.

`status` compares only the files of the bundled A2A plugin. An update can break the override without touching
them, for example by renaming a core function the plugin calls. So also run the tests against the updated
core, in a temporary copy that leaves the checkout untouched:

```bash
tmp="$(mktemp -d)"
git -C ~/.hermes/hermes-agent archive HEAD | tar -x -C "$tmp"
rm -rf "$tmp/plugins/platforms/a2a" && cp -a plugin/a2a "$tmp/plugins/platforms/a2a"
cp tests/*.py "$tmp/tests/plugins/"
(cd "$tmp" && TZ=UTC PYTHONHASHSEED=0 ~/.hermes/hermes-agent/venv/bin/python -m pytest \
    tests/plugins/test_a2a_*.py -q -p no:cacheprovider)
rm -rf "$tmp"
```

`scripts/a2a_weekly_check.sh` does both checks (about 40 seconds) and sends a Telegram message through
`hermes send` only when something is wrong (a failing test is run a second time first); `--print` shows the
message instead. To run it every Monday, copy
`scripts/a2a-weekly-check.service` and `.timer` to `~/.config/systemd/user` and run
`systemctl --user daemon-reload && systemctl --user enable --now a2a-weekly-check.timer`.

## Seeing what the agents are doing

`scripts/a2a_tasks.py` reads the audit log (`a2a_audit.jsonl`) and the async records (`a2a_pending/`) of
every profile under a Hermes root and prints one row per task: who asked whom, what, the state, the duration
and the error. It writes nothing. `--help` explains how each state is derived and how the caller's and the
peer's lines are joined. Python 3 standard library only.

```bash
scripts/a2a_tasks.py --since 24h                    # the last day, newest first, with a footer
scripts/a2a_tasks.py --problems --caller alpha --json   # failures of one caller, as JSON
```

Sample (synthetic):

```
START                CALLER  PEER        MODE      STATE       DURATION  REQUEST
2026-12-12 02:29:33  alpha   beta        -         refused            -  file refused (credentials): /home/user/.env
2026-12-12 02:27:34  alpha   beta        async     open               -  Rotate the logs of the web service
2026-12-12 02:19:33  remote  beta        -         rejected           -  -
                     error: Empty task — nothing to do.
2026-12-12 02:09:33  alpha   peer-agent  blocking  failed         30.0s  Draft the weekly status note
                     error: Peer 'peer-agent' returned an error: busy
2026-12-12 01:59:33  alpha   beta        async     completed*     5m00s  Summarise yesterday's backup log
2026-12-12 01:49:33  alpha   beta        -         replied        47.0s  Check the disk usage of /srv and report the largest directories

6 tasks shown of 6 matching, since 2026-12-11 02:37:33 (3 profiles read under /home/user/.hermes)
States: refused 1, open 1, rejected 1, failed 1, completed 1, replied 1; problems 3; open questions 0; unknown outcome 0; duration median 47.0s, max 5m00s
Resumed after a gateway restart (state marked *): 1 of the rows shown
Caller -> peer: tasks, problems, median, max duration
  alpha -> beta: 4, 1 problems, median 2m53s, max 5m00s
  alpha -> peer-agent: 1, 1 problems, median 30.0s, max 30.0s
  remote -> beta: 1, 1 problems, median -, max -
Open now (a2a_pending): 1
  alpha -> beta  age 9m58s  task task-5  Rotate the logs of the web service
Skipped: 0
```

The plugin's audit lines name their event and carry the ids that join a task's lines exactly: the caller's
request line and the peer's request line share the A2A message id (link `message_id`), the caller's outcome
line names its request's JSON-RPC id (link `rpc_id`) and the peer's task id, and that task id joins the peer's
reply, resume and chain lines and the caller's async record (link `task_id`). MODE and STATE come from these
lines: `async` or `blocking` as the request logged it, the final state of the peer's reply line, the error
or refusal of the caller's outcome line; `*` marks a task resumed after a gateway restart, and a chain line
that failed or canceled a task shows as a `note:` under its row. `--json` adds `message_id`, `context_id`,
`mode`, `resumed` and `notes` to each row, and from the lines of newer plugin versions `turn` and `turn_limit` (the
turn of the conversation), `session` (the chat the call was made from) and `progress` (the latest message of a
running task).

A task that ended with a question (`input-required`) is not counted as a problem. `question` in `--json` says
whether it is `open` or `answered` (the caller called the same peer again in the same conversation), the footer
counts the open ones, and `--problems` lists those too.

Lines written by older versions of the plugin carry none of these fields. For those lines only, the caller's
and the peer's lines are joined by identical text within 30 s (link `text+time`) or a record by peer and time
(link `peer+time`), each only when unique; `replied`, `sent` and `-` then mark what those lines cannot tell.
`sent` means that only the caller's request line exists: the outcome is unknown. It is not counted as a problem,
nor as a success: the footer and `--json` (`summary.unknown`) count it as "unknown outcome", and the live view
shows it with that label in a neutral colour.
Tests: `python3 scripts/test_a2a_tasks.py`.

### Live view: details

`monitor/a2a-monitor/` is the live A2A view. It shows the same tasks as `scripts/a2a_tasks.py` and refreshes every 2 seconds while visible:

- the page reads the width it is given, not the window's: cards instead of a table below 640 px, the detail over
  the list below 1000 px;
- the places of the agents are fractions of the map, so they fit every width. They are kept in the page's own
  storage in the app, with the window and the grouping chosen; new traffic never moves an agent you placed;
- the text of a call is written by agents, so the page formats only headings, lists, bold, code and tables, and
  shows links, images and HTML as plain text;
- each poll names the version of the data the page has. When nothing changed, the answer is about 100 bytes
  instead of the whole window.

The monitor is read-only: its data routes (`GET /api/plugins/a2a-monitor/tasks`, `/task` and `/attention`) read the audit logs and
async records under the Hermes root (`$HERMES_ROOT`, else the root of `$HERMES_HOME`, else `~/.hermes`),
write nothing and call no gateway. The page (`monitor/a2a-monitor/desktop/plugin.js`) adds an **A2A** entry to
the sidebar of the Webapp and of the native Desktop app, and polls the calls every 2 seconds while it is
on screen. For the notifications it asks `/attention` once a minute while the app is open, and for the dot in
the sidebar it asks `/tasks` every 3 seconds while the app is visible. The app has no API for a mark on a
sidebar entry, so the dot is a style that finds the entry by the app's own attributes: an app update that
renames them makes the dot disappear and nothing else. Install both on the Hermes host, restart the gateway (it mounts data routes only at start), then
reload the app:

```bash
scripts/a2a_override.sh install --monitor app     # package, scripts/a2a_tasks.py, a2a-monitor enabled, and the page
systemctl --user restart hermes-gateway.service
```

The installer places the page itself, with no `.hermes-package.json`, because a page the Desktop app copies out of
a package starts switched off in every browser, while a page placed by hand starts switched on. For the same
reason the installed package has no `desktop/` folder, and a copy the app made from an older install of this
package is replaced by ours; a folder the app manages for any other package is left alone. The package has no
tab in the deprecated `hermes dashboard`: `dashboard/dist/index.js` only keeps that program from reporting an
error.

`a2a-monitor` is enabled in `plugins.enabled` of the root home and of every profile. The Desktop app asks for the
data as the profile selected in it, and the gateway answers `404 {"detail":"Plugin not found"}` for a profile
that has not enabled the plugin; the Webapp asks as the root profile. The data covers the whole host, so every
profile shows the same view. A profile created later is enabled by the next `install`.

`status` prints `monitor data:` (path, revision, and `enabled yes`, or the homes that do not
enable `a2a-monitor`) and `monitor page:` (ours with
revision, managed by the Desktop app, or absent); `remove` deletes what the installer placed. Tests:
`~/.hermes/hermes-agent/venv/bin/python -m pytest monitor/tests -q -p no:cacheprovider` for the data routes, and
`cd monitor/tests/page && npm ci --ignore-scripts && npm test` for the page (Node 24, a real React in jsdom).

When the Desktop app runs on another computer against a remote backend, install the page from the app (see "On a
Mac or another computer"). The terminal way is to clone this repository there and run
`scripts/a2a_override.sh install --monitor page`; it places only the page and installs no override. Use one way
only: the script does not update a page installed from the app. The data comes from `install --monitor app` on the
Hermes host the app connects to.

## Tests

```bash
git -C ~/.hermes/hermes-agent worktree add /tmp/a2a-test "$(cat BASE_COMMIT)"
cd /tmp/a2a-test && git am /path/to/hermes-a2a-async/patches/*.patch
scripts/run_tests.sh tests/plugins/test_a2a_*.py
```

## Status

See `STATUS.md` for the live test results and known limits.

## Licence

MIT, the same licence as Hermes Agent. The original plugin is copyright Nous Research; the modifications are
copyright AndreaB321. See `LICENSE`.
