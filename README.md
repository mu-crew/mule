# mule

Durable long-running jobs over SSH. Start a build, test suite, migration, or
script on a remote host, close your laptop, switch Wi-Fi, or drop VPN — the job
keeps running detached under a private `tmux` server on the host, capturing its
output and real exit code on disk. Reconnect later and `mule ls`, `mule tail`,
or `mule wait` picks up right where you left off. No manual `ssh` + `tmux` +
log-redirect ceremony.

Because every dispatch and poll is a sub-second call over a private SSH control
master that `mule` never holds open, you can run many long jobs in parallel
without blocking `git fetch`, `rsync`, or choking on `MaxSessions 1` hosts
(measured on a capped host: 5 concurrent plain `ssh` calls, 1 succeeded; through
`mule`, 5 of 5). File reads and writes go over short `mule serve` batches.

Three ways in: standalone `mule` CLI for everyday remote jobs (zero agent setup
required); plugins for [mu](https://github.com/mu-crew/mu) and
[mu3](https://github.com/mu-crew/mu3) remote workers; and
a [pi](https://github.com/earendil-works/pi) extension that keeps your agent
local while its tools work on the remote tree.
[Why, with diagrams, and which jobs belong here](docs/why.md).

## Install

```sh
brew install martintrojer/tap/mule
# or: npm i -g @mu-crew/mule
# or: nix profile install github:mu-crew/mule
mule init
```

Prebuilt for Linux x64, Linux arm64 and macOS arm64. See
[docs/INSTALL.md](docs/INSTALL.md) for Debian/Ubuntu APT, Fedora/EPEL Copr,
Arch Linux Pacman, mise, Cargo (`cargo install mule-cli`), and release
tarballs. The host needs `tmux`.

Run `mule init` after installing or upgrading. It seeds the config if missing,
prints the master command for each host (it opens none), and registers the
bundled `mu-plugin-mule` with [mu](https://github.com/mu-crew/mu) if `mu` is
on `PATH`, and `mu3-plugin-mule` with [mu3](https://github.com/mu-crew/mu3)
if `mu3` is on `PATH`. It creates no mu or mu3 host profiles. mu and mu3
require a plugin owned by you or root (such as a Nix store install) that is
not group- or world-writable.

## Set up a host

`mule init` writes a commented template to `~/.config/mule/config.toml` if it
is missing. Add a host section such as `[hosts.build]`; the section name is
both the default SSH target and what `--host` takes.

Rerun `mule init` and run the SSH command it prints for your host. mule never
opens the control master itself: it can require a hardware-key tap. Without
it, a job command exits 3 and prints the command again.

## 30-second demo

```console
$ mule run 'cargo test --workspace'
f61454
# ... close your laptop, switch networks, come back later ...
$ mule ls
$ mule poll f61454
running
$ mule wait f61454; echo $?
0
$ mule tail f61454
```

`mule run --wait` combines dispatch, live output and the job's exit code (if
your connection drops while waiting, the remote job keeps going). mule's flags
go before the command. Also supports timeouts (`--max-secs`), idempotent
dispatch (`--key`), and full-screen TUI jobs (`--tui`). See the
[usage guide](docs/usage.md) for choosing a command and cleaning up jobs.

## Use it from mu and mu3

`mu-plugin-mule` is mule's plugin for mu: mu runs `exec` and persistent `lease`
workers (bound tmux views with a file handle) through mule's private connection
instead of holding a session itself. After `mule init`:

```sh
mu host add box --plugin mule --fetch '<your fetch command>'
mu host check box
```

`mu3-plugin-mule` is mule's plugin for mu3: mu3 checks the host, prepares and
observes a remote workspace, and fetches a run's commits through the same
private connection. After `mule init`:

```sh
mu3 host add box --plugin mule --host-ref box
mu3 host check box
```

`--host-ref` is the mule host name (`[hosts.box]`). Details for mu (including
setup, `lease` capabilities, and exit codes) are in
[docs/usage.md](docs/usage.md#as-a-mu-plugin-mu-plugin-mule); mu3 setup is in
[docs/usage.md](docs/usage.md#as-a-mu3-plugin-mu3-plugin-mule).

## Use it from pi

`@mu-crew/mule` is also a pi package. With `pi install npm:@mu-crew/mule` and
`--mule build:/path/to/worktree`, pi's read, write, edit, bash, grep, find and
ls run on the host while the agent loop, its session and its credentials stay
on your machine. mu starts this for you with `mu agent spawn --mule`.
Details in [pi/README.md](pi/README.md).

## Exit 3 needs a human. Stop and ask.

Exit 3 means the control master is missing, and opening one can need a physical
act: touching a hardware key, typing a one-time code. If you are an agent or a
script and get exit 3, **stop and ask the operator to run the printed command.**
Callers that need to tell mule's 3 from a command's own 3 pass
`--strict-codes`: the command's 3 then reads 8, so 3 always means handback (8
is ambiguous, it may be the command's own). Do not retry, do not run `ssh -MNf` yourself (it fails silently without a
terminal), and do not fall back to `ssh host command`, which holds the session
for the whole job: the failure mule exists to remove.

## More

| Doc | For |
| --- | --- |
| [docs/why.md](docs/why.md) | Why plain SSH breaks (dropped links + session caps), measurements, which jobs belong here |
| [docs/usage.md](docs/usage.md) | Start a job, reconnect, read its output and exit code, and clean up |
| [pi/README.md](pi/README.md) | The pi extension: remote workspace tools, policy, setup |
| [SPEC.md](SPEC.md) | Design, invariants, failure behaviour, reproducing the cap locally |
| [RELEASING.md](RELEASING.md) | Cutting a release |

---

Part of [mu-crew](https://github.com/mu-crew). Written mostly by AI coding agents, with a human reviewing what ships, and built for running them.
