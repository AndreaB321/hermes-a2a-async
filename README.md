# hermes-a2a-async

An extended version of Hermes Agent's bundled A2A (agent-to-agent) plugin. It is installed as a per-profile
override and leaves the Hermes core untouched.

## What it adds

| Capability | How it works |
|---|---|
| **Async calls**: the caller's turn ends at once and the result arrives later as a new message in the same chat, as with Kanban. | `a2a_call` with `wait=false`, or `async: true` on the peer in `a2a_agents`. The peer answers `SendMessage` with `returnImmediately` and the task id in `WORKING`. A per-profile follower keeps a `SubscribeToTask` stream open, polls `GetTask` every 30 s as a safety net, and injects the result with `ctx.inject_message`. Pending tasks are saved in `<profile home>/a2a_pending/` and survive a gateway restart. Delivered results are kept for 7 days as `*.delivered.json`. |
| **Long tasks** | An async task has no reply window. If the agent moves a long command to a background process, the task stays open until the process-completion turn replies. A safety net closes it 10 minutes after the processes have ended. |
| **Status and progress** | `a2a_task_get`, `a2a_task_list`. The agent's interim text becomes the task's progress. |
| **Cancel** | `a2a_task_cancel` stops the running turn the same way `/stop` does. Command replies no longer complete a task. |
| **Side question** | `a2a_ask` asks a busy agent about its running task without disturbing it. It uses the Hermes extension method `hermes/askTask`, built on core's `/btw` side-question engine, and the question carries the task's own request and progress. |
| **Files (same host only)** | `a2a_call(files=[...])`. Files are copied into `<root>/a2a_exchange/<context>/` after a check of each path (regular file, last component not a symlink, at most 10 files of 100 MB); the receiver checks path, symlinks, size and sha256. There is no restriction on which directories a file may be sent from. The peer returns files with `[A2A_FILE] <path>` from the task's own context folder. They arrive in `<caller home>/a2a_files/<context>/`. File transfer with remote peers is refused. Exchange files are cleaned up after 7 days. |
| **Safety** | Peer text injected into a session is framed as untrusted and its delimiters are neutralised, also in variant spellings. Peer-chosen states and ids are shown only as known states and safe labels. An async call made from inside an A2A task, or from a session that cannot be woken later, runs blocking. Returned files can only come from the task's own folder. Remote peers can send no files. |

Full design: `plugin/a2a/README.md` and `plugin/a2a/DESIGN.md`.

## Layout

| Path | What it is |
|---|---|
| `plugin/a2a/` | The plugin, a drop-in replacement for `hermes-agent/plugins/platforms/a2a/`. |
| `tests/` | The new and changed tests. They run inside a Hermes checkout (see below). |
| `patches/` | The same change as `git format-patch` commits against `BASE_COMMIT`, ready for an upstream PR. |
| `BASE_COMMIT` | The hermes-agent commit the plugin was built and tested on. |
| `scripts/a2a_override.sh` | Installs, removes and reports on the override. |

## Install

```bash
scripts/a2a_override.sh install      # copies plugin/a2a into <home>/plugins/platforms/a2a of every Hermes home
                                     # and adds platforms/a2a to each profile's plugins.enabled
systemctl --user restart hermes-gateway.service
scripts/a2a_override.sh status       # installed revision per home, and upstream drift of the bundled plugin
```

When `install` or `remove` edits a `config.yaml`, it keeps the previous file as
`config.yaml.a2a-override.bak`. A config it cannot edit safely is left unchanged, with a warning.
`bash scripts/test_a2a_override.sh` tests the script against temporary roots.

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

## Remove

```bash
scripts/a2a_override.sh remove && systemctl --user restart hermes-gateway.service
```

`remove` deletes the installed copy and also removes `platforms/a2a` from `plugins.enabled` in that home's `config.yaml` (the original is kept as `config.yaml.a2a-override.bak`).

## After every `hermes update`

Run `scripts/a2a_override.sh status`. If the bundled plugin changed since `BASE_COMMIT`, rebase the patches onto the
new hermes-agent, run the tests, sync `plugin/a2a` and reinstall.

## Tests

```bash
git -C ~/.hermes/hermes-agent worktree add /tmp/a2a-test "$(cat BASE_COMMIT)"
cd /tmp/a2a-test && git am /path/to/hermes-a2a-async/patches/*.patch
scripts/run_tests.sh tests/plugins/test_a2a_*.py
```

## Status

See `STATUS.md` for the live test results and known limits.
