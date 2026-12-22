# RFC 0009: Slot Supervisors and Upgrades Without a Pause

- **Status:** Active (Implemented for `local_slots`)
- **Scope:** `crates/locktender-runner` (`local_runner`), `crates/locktender-core` (boot recovery), `crates/locktender-cli` (`broker`, `upgrade`)

---

## 1. Problem

The daemon was the parent of every slot command: it read the output, enforced the timeout and collected the exit status. A run could not outlive it, so:

- an in-place upgrade had to **drain** first. One 14-minute batch kept every project of the host from starting anything for 14 minutes;
- a daemon crash threw away all running batches.

## 2. Design

A small process per run, the **slot supervisor**, sits between the daemon and the slot command. It is the daemon's own binary started as the hidden `locktender slot-supervisor`.

```mermaid
flowchart LR
  D[daemon] -->|request, SIGTERM| S[slot supervisor]
  S -->|own process group / scope| C[slot command]
  S -->|started, rss, result| F[(runs/)]
  D -->|poll| F
```

The supervisor spawns the command, writes the log, samples memory, enforces `timeout_mins`, kills the process group or cgroup scope, and publishes the result. The daemon only starts, polls and stops supervisors. The environment of the slot command does not change.

### 2.1 Files

`<root_dir>/runs/`, one set per slot, replaced by the next run of the slot:

| File | Writer | Content |
|---|---|---|
| `slot-<n>.json` | daemon | Run request. The supervisor inherits it as stdin, **locked** |
| `slot-<n>.started.json` | supervisor | Its pid, the process group and scope unit of the command |
| `slot-<n>.rss` | supervisor | Current memory in MiB, once a second |
| `slot-<n>.result.json` | supervisor | Outcome, log tail and metrics; appears atomically |

**Liveness is the lock, not a pid.** The daemon locks the request file before it spawns the supervisor, which inherits the open file. The kernel drops the lock when the supervisor is gone, however it died, so a pid reused after a crash or reboot is never mistaken for a run. A pid is signalled only while the lock is held.

| Lock | Result file | Meaning |
|---|---|---|
| held | any | running |
| free | present | finished |
| free | absent | the supervisor was killed: reported as exit status 75 (transient infrastructure failure, retried) |

### 2.2 Daemon start

`QueueState::resume_after_restart` keeps an active batch when

1. its slot is still configured and a run with the same batch, commit and attempt is running or finished, or the batch had already completed and waits for its parent or for a drift check; and
2. its speculative parent, if any, is kept too.

Everything else is requeued as before. Runs that match no kept batch are stopped before the queue starts. A result stays on disk until the next run of its slot, so a crash between reading it and saving the queue state loses nothing.

### 2.3 Upgrade

A validated binary still stops new runs first, but the wait is only for what cannot be handed over: Docker, SSH and external CI runs, and a fetch or clone in progress. Supervised runs do not count. The daemon then **replaces itself with `exec`**:

- the pid stays, so the service manager sees no exit and `KillMode=` does not matter;
- supervisors stay children of the same process;
- if `exec` fails, the daemon exits with status 75 as before and is restarted by the service manager.

The environment is inherited. A changed `EnvironmentFile=` needs `systemctl restart`.

### 2.4 Stop and crash

- **Stop** (`systemctl stop`, `restart`, Ctrl-C) cancels all runs. The daemon cannot tell a restart from a stop.
- **Crash:** the runs continue if the service manager leaves them alone. systemd does so only with `KillMode=process`; with `mixed` or `control-group` it kills them and the batches are requeued.
- **No orphans:** the daemon holds a lock on `<root_dir>/daemon.lock`. A supervisor that finds it free for 10 minutes kills its command and exits. `timeout_mins` applies in any case.
- The same lock keeps a second daemon away from the `root_dir`.

### 2.5 Versions

A supervisor runs the binary of the daemon that started it (`/proc/self/exe`), so request and supervisor always match. Across an upgrade the new daemon reads files written by the old one. They carry a `format` number; `pid` and `pgid` in the started file never change meaning. A run of an unknown format is stopped and its batch requeued.

## 3. Alternatives

- **`exec` alone**, handing over pipes and timers: does not survive a crash, and every in-memory detail becomes a versioned interface.
- **A `systemd-run --user` scope per run:** moves the tests out of the daemon's slice and its CPU, memory and IO settings, and works on systemd hosts only.
- **`setsid` and a pid file:** no reliable liveness, no result if the daemon is down when the command ends.

## 4. Limits

- `docker_slots`, `remote_slots` and `external_ci` still drain.
- Flaky detection compares attempts in memory. If the daemon is replaced between the first attempt and the retry, that one flake is not recorded.
- Under `local_slots` a slot command has the daemon's uid and could forge a result file, just as it could already signal the daemon or replace its binary. Untrusted contributors require `docker_slots`.
