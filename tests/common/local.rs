//! Test layer 2 for remote scripts: run them for real under `sh`, on this
//! machine, against a private tmux server.
//!
//! The `Fake` transport answers whatever it was told to, so it cannot see a
//! wrong script. [`Local`] executes the exact script mule built, with
//! `$XDG_STATE_HOME` pointed at a per-test directory, so the job state it
//! writes is files a test can read and break. No sshd, no master: layer 3
//! covers the channel; this covers the shell.

#![allow(dead_code)] // Each test binary uses a different subset.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};

use mule::config::{Config, Host};
use mule::transport::{MuxOp, Output, Transport};

/// Point this test binary's own lock directory at a temp dir, once.
///
/// `Transport::run` takes the ticket lock under `$XDG_STATE_HOME`, and
/// without this every run would write lock directories into the developer's
/// real `~/.local/state/mule`. `set_var` is safe here because it runs once,
/// before any thread reads it.
pub fn isolate_state() -> &'static Path {
    static STATE: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    STATE.get_or_init(|| {
        let dir = scratch("local-state");
        unsafe { std::env::set_var("XDG_STATE_HOME", &dir) };
        dir
    })
}

/// Forks take the read side, writes of an executable the write side. Writing
/// a script and exec'ing it while another thread forks fails ETXTBSY (the
/// fork inherits the write fd for an instant): seen as a flaky `-O check`
/// reporting a down master, 3 of 10 runs, once tests rewrote shims in
/// parallel with plugin spawns.
pub static SPAWN_GATE: std::sync::RwLock<()> = std::sync::RwLock::new(());

/// Write an executable that no fork of this process can hold open.
///
/// The gate covers the spawns that take its read side. It cannot cover one
/// inside the library (`spawn_fed` forks and then waits in one call), so the
/// bytes go through a `tee`: this process never has the file open for
/// writing, and `tee`, which forks nothing, has exited by the return.
pub fn write_exec(path: impl AsRef<Path>, text: impl AsRef<[u8]>) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;
    let _g = SPAWN_GATE.write().unwrap();
    let path = path.as_ref();
    let mut tee = Command::new("tee")
        .arg(path)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()?;
    let wrote = tee.stdin.take().expect("piped").write_all(text.as_ref());
    let status = tee.wait()?;
    wrote?;
    if !status.success() {
        return Err(std::io::Error::other(format!("tee: {status}")));
    }
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755))
}

/// Copy an executable to where a test will run it, under the gate's write
/// side for the whole copy (see [`SPAWN_GATE`]). Three CI runs on Linux
/// failed with `Text file busy` on a copy made outside it.
pub fn copy_exec(from: impl AsRef<Path>, to: impl AsRef<Path>) -> std::io::Result<u64> {
    let _g = SPAWN_GATE.write().unwrap();
    std::fs::copy(from, to)
}

/// The live processes (`pid`, command line) in any of the process groups
/// `groups`, or why they could not be listed. A zombie runs nothing, so it
/// is not one of them.
pub fn live_in_groups(groups: &[u32]) -> Result<Vec<(u32, String)>, String> {
    let out = Command::new("ps")
        .args(["-axww", "-o", "pid=,pgid=,stat=,command="])
        .output()
        .map_err(|e| format!("cannot run ps: {e}"))?;
    if !out.status.success() || out.stdout.is_empty() {
        return Err(format!("ps failed: {}", out.status));
    }
    Ok(String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|line| {
            let mut words = line.split_whitespace();
            let pid = words.next()?.parse().ok()?;
            let group: u32 = words.next()?.parse().ok()?;
            let stat = words.next()?;
            (groups.contains(&group) && !stat.starts_with('Z'))
                .then(|| (pid, words.collect::<Vec<_>>().join(" ")))
        })
        .collect())
}

pub fn path_executable(name: &str) -> Option<PathBuf> {
    use std::os::unix::fs::PermissionsExt;

    std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|dir| dir.join(name))
        .find(|path| {
            std::fs::metadata(path)
                .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
        })
        .map(|path| std::path::absolute(path).unwrap())
}

pub fn test_shells(optional: &[&str]) -> impl Iterator<Item = PathBuf> {
    std::iter::once(PathBuf::from("/bin/sh")).chain(optional.iter().filter_map(|name| {
        path_executable(name).or_else(|| {
            let path = Path::new("/bin").join(name);
            path.is_file().then_some(path)
        })
    }))
}

/// Is tmux here at all? Layer 2 skips, saying so, when it is not.
pub fn tmux_available() -> bool {
    let _g = SPAWN_GATE.read().unwrap();
    Command::new("tmux").arg("-V").output().is_ok()
}

/// A fresh scratch directory under the temp dir.
pub fn scratch(tag: &str) -> PathBuf {
    scratch_in(&std::env::temp_dir(), tag)
}

/// A scratch directory under /tmp keeps Unix socket paths short on macOS.
pub fn scratch_in(base: &Path, tag: &str) -> PathBuf {
    static SEQ: AtomicU32 = AtomicU32::new(0);
    let dir = base.join(format!(
        "mule-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    // Pids are reused, and nothing removes these dirs: a later run with
    // this run's pid found an old run's job file and fence in its scratch
    // dir (all of tests/attach.rs failed at once). Start empty.
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A FIFO nobody writes: an op's `head` of it blocks in `open` until
/// something kills the op, which stands in for a slow host op.
///
/// Dropped, it releases any reader still blocked and removes the name, so a
/// test that fails before the op is killed leaves nothing behind. Without
/// that, a reader in an op's own session outlived the test: the test's group
/// kill does not reach it, and unlinking the FIFO, killing serve or closing
/// the master do not end an `open` already blocked (review, 2026-11-22: a
/// `head` still blocked after the test exited 101). An `O_RDWR` open never
/// blocks and is a writer, so it completes the reader's `open`; the name goes
/// before the fd closes, so no later reader can block, and the close hands
/// every reader EOF.
pub struct Fifo(PathBuf);

impl Fifo {
    pub fn new(path: PathBuf) -> Self {
        let c = std::ffi::CString::new(path.to_str().unwrap()).unwrap();
        // SAFETY: mkfifo(3) on a NUL-terminated path we own.
        assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
        Self(path)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Fifo {
    fn drop(&mut self) {
        let held = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&self.0);
        let _ = std::fs::remove_file(&self.0);
        drop(held);
    }
}

/// A private tmux server name, killed (socket file included) on drop.
pub struct LocalTmux {
    pub socket: String,
}

impl LocalTmux {
    pub fn new(tag: &str) -> Self {
        static SEQ: AtomicU32 = AtomicU32::new(0);
        Self {
            socket: format!(
                "mule-l2-{}-{tag}-{}",
                std::process::id(),
                SEQ.fetch_add(1, Ordering::Relaxed)
            ),
        }
    }

    /// The configured host using this server.
    pub fn host(&self) -> Host {
        isolate_state();
        Config::parse(&format!(
            "[hosts.local]\ntarget = \"local\"\ntmux_socket = \"{}\"\n",
            self.socket
        ))
        .unwrap()
        .host(None)
        .unwrap()
        .clone()
    }

    /// Build a command that can start the server without loading user config.
    pub fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new("tmux");
        command
            .args(["-L", &self.socket, "-f", "/dev/null"])
            .args(args);
        command
    }

    pub fn has_session(&self, name: &str) -> bool {
        Command::new("tmux")
            .args(["-L", &self.socket, "has-session", "-t", name])
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|s| s.success())
    }

    /// [`pane_groups`] of this server.
    pub fn pane_groups(&self) -> Vec<u32> {
        pane_groups(&self.socket)
    }
}

/// The process group of each pane on the server `socket`, none if it is down.
/// tmux makes a pane's first process the leader of its own session, and every
/// shell of a job stays in it.
pub fn pane_groups(socket: &str) -> Vec<u32> {
    let out = Command::new("tmux")
        .args(["-L", socket, "list-panes", "-a", "-F", "#{pane_pid}"])
        .stderr(Stdio::null())
        .output()
        .expect("tmux failed to spawn");
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|pid| pid.trim().parse().ok())
        .collect()
}

impl Drop for LocalTmux {
    fn drop(&mut self) {
        let _g = SPAWN_GATE.read().unwrap();
        // Ask for the socket path before killing, as layer 3 does: kill-server
        // leaves the file behind.
        let path = Command::new("tmux")
            .args([
                "-L",
                &self.socket,
                "display-message",
                "-p",
                "#{socket_path}",
            ])
            .stderr(Stdio::null())
            .output()
            .ok()
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .filter(|p| !p.is_empty());
        let _ = Command::new("tmux")
            .args(["-L", &self.socket, "kill-server"])
            .stderr(Stdio::null())
            .status();
        let fallback = Command::new("id")
            .arg("-u")
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| {
                let uid = String::from_utf8_lossy(&o.stdout).trim().to_string();
                let base = std::env::var("TMUX_TMPDIR").unwrap_or_else(|_| "/tmp".into());
                PathBuf::from(base)
                    .join(format!("tmux-{uid}"))
                    .join(&self.socket)
            });
        for p in path.map(PathBuf::from).into_iter().chain(fallback) {
            let _ = std::fs::remove_file(p);
        }
    }
}

/// Runs every script under `sh -c` here, with `$XDG_STATE_HOME` at `state`.
/// The master is always up: there is none to lose.
pub struct Local {
    pub state: PathBuf,
    /// Prepended to `PATH`, for a test that shims a remote tool.
    pub path_prefix: Option<PathBuf>,
    /// The "remote" login shell. `sh` by default; a real host's may be zsh,
    /// whose glob and splitting rules differ.
    pub shell: &'static str,
}

impl Local {
    pub fn new(state: &Path) -> Self {
        Self {
            state: state.to_path_buf(),
            path_prefix: None,
            shell: "sh",
        }
    }

    /// The jobs root the scripts write under.
    pub fn jobs(&self) -> PathBuf {
        self.state.join("mule/jobs")
    }
}

impl Transport for Local {
    fn run_unlocked(&self, _: &Host, script: &str) -> anyhow::Result<Output> {
        let path = std::env::var("PATH").unwrap_or_default();
        let path = match &self.path_prefix {
            Some(dir) => format!("{}:{path}", dir.display()),
            None => path,
        };
        let out = Command::new(self.shell)
            .args(["-c", script])
            .env("PATH", path)
            .env("XDG_STATE_HOME", &self.state)
            .stdin(Stdio::null())
            .output()?;
        Ok(Output {
            stdout: out.stdout,
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
            code: out.status.code().unwrap_or(-1),
        })
    }

    fn mux_op(&self, _: &Host, op: MuxOp) -> anyhow::Result<Output> {
        Ok(match op {
            MuxOp::Check => Output {
                stdout: Vec::new(),
                stderr: "Master running (pid=1)\r\n".into(),
                code: 0,
            },
            _ => Output::ok(""),
        })
    }
}

/// Wait up to `secs` for `done`.
pub fn wait_until(what: &str, secs: u64, mut done: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(secs);
    while !done() {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

/// Ends each script in a [`ShimHost`]'s call log.
const SHIM_CALL_END: &str = "--mule-shim-call-end--";

/// The mule binary, with an `ssh` on `PATH` that runs every script right
/// here: layer 2 for a whole verb, its CLI and exit codes included.
///
/// mule's own `Command::new("ssh")` finds the shim, which answers every mux
/// op (an argument that is exactly `-O`; a TUI dispatch script contains
/// ` -O ` too, as `pipe-pane -O`) as a live master (or as none, while [`ShimHost::master_down`] holds) and
/// runs the script -- ssh's last argument -- under `sh`. Remote and local
/// state are then the same directory, `state`, as on the loopback sshd.
pub struct ShimHost {
    pub dir: PathBuf,
    pub state: PathBuf,
    pub config: PathBuf,
    pub tmux: LocalTmux,
}

impl ShimHost {
    pub fn new(tag: &str) -> Self {
        let host = Self::without_ssh(tag);
        let dir = &host.dir;
        let shim = dir.join("ssh");
        write_exec(
            &shim,
            format!(
                "#!/bin/sh\n\
                 for arg; do if [ \"$arg\" = -O ]; then\n\
                   [ -e {down} ] && {{ echo 'Control socket connect: No such file or directory' >&2; exit 255; }}\n\
                   echo 'Master running (pid=1)' >&2; exit 0; fi; done\n\
                 for last; do :; done\n\
                 printf '%s\\n{sep}\\n' \"$last\" >> {calls}\n\
                 [ -e {down} ] && exit 255\n\
                 exec sh -c \"$last\"\n",
                down = mule::cli::shell_quote(dir.join("master-down").to_str().unwrap()),
                calls = mule::cli::shell_quote(dir.join("ssh.calls").to_str().unwrap()),
                sep = SHIM_CALL_END,
            ),
        )
        .unwrap();
        // Run it once now: the first exec of a fresh script on macOS can take
        // seconds (scan), and mule gives `-O check` 2 s -- a healthy master
        // read as down, 2 of 10 loaded runs.
        {
            let _g = SPAWN_GATE.read().unwrap();
            let _ = Command::new(&shim).arg("-O").output();
        }
        host
    }

    /// A host whose `ssh` is a link to `ssh`, a shim that names nothing of
    /// the host's own. One file for many hosts: macOS scans each new
    /// executable at its first run (141ms median against 14ms for a link to
    /// one already scanned), and the fault sweeps make over a thousand hosts.
    pub fn with_ssh(tag: &str, ssh: &Path) -> Self {
        let host = Self::without_ssh(tag);
        std::os::unix::fs::symlink(ssh, host.dir.join("ssh")).unwrap();
        host
    }

    fn without_ssh(tag: &str) -> Self {
        let dir = scratch(tag);
        let state = dir.join("state");
        std::fs::create_dir_all(&state).unwrap();
        let tmux = LocalTmux::new(tag);
        let config = dir.join("config.toml");
        std::fs::write(
            &config,
            format!(
                "[hosts.shim]\ntarget = \"shim\"\nsocket = \"{}\"\ntmux_socket = \"{}\"\n",
                dir.join("mule.sock").display(),
                tmux.socket
            ),
        )
        .unwrap();
        Self {
            dir,
            state,
            config,
            tmux,
        }
    }

    pub fn jobs(&self) -> PathBuf {
        self.state.join("mule/jobs")
    }

    /// Every script handed to the shim for a session, in order: what mule
    /// tried to run, recorded before the shim runs it (or refuses it as a
    /// down master), so an attempt shows even if it never got to act.
    pub fn ssh_calls(&self) -> Vec<String> {
        std::fs::read_to_string(self.dir.join("ssh.calls"))
            .unwrap_or_default()
            .split(&format!("{SHIM_CALL_END}\n"))
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect()
    }

    /// Take the master away, or bring it back.
    pub fn master_down(&self, down: bool) {
        let flag = self.dir.join("master-down");
        if down {
            std::fs::write(flag, "").unwrap();
        } else {
            let _ = std::fs::remove_file(flag);
        }
    }

    /// `PATH` with the shim first, then `extra` (a tool shim), then the rest.
    pub fn path_env(&self, extra: Option<&Path>) -> String {
        let rest = std::env::var("PATH").unwrap_or_default();
        match extra {
            Some(extra) => format!("{}:{}:{rest}", self.dir.display(), extra.display()),
            None => format!("{}:{rest}", self.dir.display()),
        }
    }

    pub fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_mule"));
        command
            .arg("--config")
            .arg(&self.config)
            .args(args)
            .env("PATH", self.path_env(None))
            .env("XDG_STATE_HOME", &self.state)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    }

    pub fn mule(&self, args: &[&str]) -> std::process::Output {
        self.command(args).output().expect("mule failed to spawn")
    }
}

impl Drop for ShimHost {
    fn drop(&mut self) {
        use std::os::unix::fs::PermissionsExt;
        // A test that broke a mode to make a check fail may have unwound
        // before restoring it.
        let _ = std::fs::set_permissions(&self.state, std::fs::Permissions::from_mode(0o700));
        let _ = std::fs::set_permissions(
            self.state.join("mule"),
            std::fs::Permissions::from_mode(0o700),
        );
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

pub fn job_ids(root: &Path) -> std::collections::BTreeSet<String> {
    match std::fs::read_dir(root) {
        Ok(entries) => entries
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Default::default(),
        Err(e) => panic!("read jobs in {}: {e}", root.display()),
    }
}

pub fn claim_by(host: &ShimHost, id: &str, key: &str, claimer: &mule::claimer::Claimer) {
    let dir = host.jobs().join(id);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("claim"), format!("{}\n", claimer.line())).unwrap();
    std::fs::write(dir.join("key"), format!("{key}\n")).unwrap();
}

/// Obtain a PID of a child that has already been reaped.
pub fn dead_pid() -> u32 {
    let mut child = Command::new("true").spawn().unwrap();
    let pid = child.id();
    child.wait().unwrap();
    pid
}

pub fn json(out: &std::process::Output) -> serde_json::Value {
    serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|e| panic!("not JSON ({e}): {:?} / {}", stdout(out), stderr(out)))
}

pub fn stdout(out: &std::process::Output) -> String {
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

pub fn stderr(out: &std::process::Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}
