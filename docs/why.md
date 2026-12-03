# Why mule exists, and which jobs belong in it

## Why plain SSH breaks for long-running work

Running a long command with `ssh host make` ties the job's life to your SSH
connection. Two things go wrong immediately:

1. **Close your laptop and the job is gone.** Sleep, a Wi-Fi switch, or a VPN
   drop kills the pipe — taking the build with it, or leaving an orphan whose
   logs and exit code you can no longer get back. The manual workaround (SSH in,
   start `tmux`, name a session, redirect stdout/stderr to a file, remember to
   capture `$?`, reattach later) is tedious for humans and brittle for scripts
   and agents.
2. **A held session blocks everything else.** On hosts that cap sessions per
   connection (`MaxSessions 1`), one long command holds the only channel for its
   entire run, and every other tool's `ssh` fails with an error that looks like
   bad credentials:

```
  your machine                        host (MaxSessions 1)
  +--------------+                    +----------------------+
  | ssh host make|===================>| make        (12 min) |
  | git fetch    |--X refused         |                      |
  | rsync        |--X refused         | one channel, in use  |
  | collector    |--X refused         |                      |
  +--------------+                    +----------------------+

  the refusal reads as: Permission denied (keyboard-interactive)
  which is about sessions, not credentials
```

Measured with `MaxSessions 1`: five concurrent calls produced **1 success out of
5** ungated, **5 out of 5** gated.

## How mule fixes both

mule uses a private SSH control master on its own `ControlPath` and touches it
only for sub-second calls: dispatch the job detached under a private `tmux`
server on the host, then later read the log and exit code it leaves on disk.

```
  your machine                        host
  +--------------+                    +----------------------+
  | mule run make|--- 125ms --------->| tmux -> make (12 min)|
  |              |<-- job id ---------|          |           |
  | (laptop shut)|                    |          | (runs on) |
  | git fetch    |===================>|          v           |
  | rsync        |===================>|   log, rc on disk    |
  | collector    |===================>|          |           |
  | mule wait id |--- 125ms --------->|<---------+  reads rc |
  +--------------+                    +----------------------+

  ---> mule's own connection    ===> everyone else's, uncontended
```

That gives you both properties at once:

- **Durability.** The job outlives your laptop, your terminal, and the SSH
  connection. Reopen the master later and `mule ls`, `mule tail`, and
  `mule wait` still return the full log and exact exit code.
- **Zero contention.** The SSH channel is free again before the work starts,
  and other tools stay on their own connections. Measured on a `MaxSessions 1`
  host: while a multi-minute job ran through mule, a concurrent plain `ssh dev`
  still succeeded.

## Which jobs belong here

A job runs **on the host**, detached, with no terminal and no route back to you.
That decides the fit, not the program:

```
  mule run 'rsync /data/a/ /data/b/'          OK   both ends on the host
  mule run 'rsync /data/ other-host:/data/'   OK   host to a third machine
  mule run 'rsync /data/ your-laptop:/data/'  NO   needs a route back to you
  rsync host:/data/ ~/local/                  NO   not a job: one end is here
```

The last two are the same mistake. A job cannot reach the machine that
dispatched it, because a laptop behind NAT has no inbound route -- which is why
collection is always orchestrator-pull. Give `rsync`, `scp` and `git push` their
own control master on their own `ControlPath`: two masters were measured
carrying traffic concurrently, so they take nothing from mule and mule takes
nothing from them.

Dispatch costs about **125ms**, against **33ms** for a bare `ssh` over an
existing master.

| Command | Use mule? |
| --- | --- |
| Anything that must survive a closed laptop, dropped VPN, or dead SSH link | Yes. The job keeps running and you get the log and real exit code back later. |
| Test suite, build, migration, long-running script | Yes. No tmux babysitting, and minutes of held channel won't starve other tools. |
| Several long commands at once | Yes. Runs in parallel cleanly; ungated on `MaxSessions 1`, only 1 of 5 succeeded. |
| A transfer between the host and a *third* machine | Yes. Both endpoints are remote. |
| `git rev-parse`, a status poll, a state collector | Usually direct. Use mule if refusal can look like success: 8 concurrent bare `rev-parse` polls returned 1 sha and 7 empty results; mule dispatched all 8. |
| A transfer to or from *this* machine | No. A job cannot reach its dispatcher. |
| A TUI command that can live in remote tmux | Yes, explicitly with `run --tui`; interact through murmur or mu. |

**Threshold: roughly one second.** The cost of a long call is not paid by you --
it is paid by every other tool that needs the channel while you hold it. So the
question is not "is 125ms of dispatch worth it to me" but "how long am I willing
to break `git fetch` for". One second is already a long outage.

Below that, a direct call is cheaper when failure is loud. Route through mule
when refusal can be mistaken for a valid empty result.

Design, invariants and the local `sshd` reproduction: [SPEC.md](../SPEC.md).
