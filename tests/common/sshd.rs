//! A throwaway `sshd` with `MaxSessions 1`, on loopback.
//!
//! Test layer 3. Every invariant mule exists for is a property of a
//! session-capped ssh connection, and the original design notes concluded none
//! of it was reachable without a real capped host. That was wrong: a non-root
//! `sshd` on an ephemeral port reproduces the contention exactly, including the
//! misleading `Permission denied` fallback, with no hardware token and no
//! remote machine.
//!
//! This fixture is the difference between the design's central claims being
//! verified continuously and being verified by hand. Bugs already found by
//! driving a real sshd manually, all invisible to the `Fake` transport: an
//! unquoted `--cwd` splitting on a space, a sentinel offset overflowing
//! `tail -c +N`, job state colliding with lock files, a job id reaching the
//! remote shell as syntax, and a missing `-f /dev/null` costing 9x on dispatch.

#![allow(dead_code)] // Each test binary uses a different subset.

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use mule::cli::shell_quote;

/// Where the real `sshd` lives. Not on `PATH` for a non-root user on macOS.
const SSHD: &str = "/usr/sbin/sshd";

fn sshd_path() -> PathBuf {
    // macOS can refuse the system sshd's pre-auth sandbox even in tmux.
    // Allow a portable OpenSSH build to exercise the same loopback fixture.
    std::env::var_os("MULE_TEST_SSHD").map_or_else(|| PathBuf::from(SSHD), PathBuf::from)
}

/// A running `sshd`, its key material, and a `PATH` shim so mule's `ssh` calls
/// reach it.
pub struct Sshd {
    pub dir: PathBuf,
    pub port: u16,
    /// mule's private `ControlPath`, once [`Sshd::open_master`] has run.
    pub socket: PathBuf,
    pub state_root: PathBuf,
    pid: Option<u32>,
}

/// Owns one control master and closes it even when a test unwinds.
pub struct Master {
    ssh: PathBuf,
    socket: PathBuf,
}

impl Drop for Master {
    fn drop(&mut self) {
        let _ = Command::new(&self.ssh)
            .arg("-S")
            .arg(&self.socket)
            .args(["-O", "exit", "127.0.0.1"])
            .output();
    }
}

/// Is this environment able to run the layer at all?
///
/// Returns a reason when it cannot, so a skip prints something actionable
/// rather than passing silently. A test that quietly does nothing is worse than
/// no test.
pub fn unavailable() -> Option<String> {
    if std::env::var_os("MULE_SKIP_SSHD").is_some() {
        return Some("MULE_SKIP_SSHD is set".into());
    }
    let sshd = sshd_path();
    if !sshd.is_file() {
        return Some(format!("{} is not present", sshd.display()));
    }
    if Command::new("ssh").arg("-V").output().is_err() {
        return Some("ssh is not on PATH".into());
    }
    None
}

/// Ask the OS for a free port, then release it.
///
/// Racy in principle, and the alternative — a hardcoded port — is worse: it
/// collides with a previous run's leaked daemon and fails in a way that looks
/// like an auth problem.
fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("cannot bind a loopback port")
        .local_addr()
        .unwrap()
        .port()
}

fn run(cmd: &mut Command) -> std::process::Output {
    let out = cmd.output().expect("spawn failed");
    assert!(
        out.status.success(),
        "{cmd:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    out
}

fn config_quote(value: &str) -> String {
    format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\""))
}

fn succeeds_until(cmd: &mut Command, deadline: Instant) -> bool {
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("ssh shim failed to spawn");
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status.success();
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return false;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

impl Sshd {
    /// Start a daemon. Panics if [`unavailable`] would have returned a reason.
    pub fn start() -> Self {
        assert!(unavailable().is_none(), "checked by the caller");

        let dir =
            std::env::temp_dir().join(format!("mule-sshd-{}-{}", std::process::id(), next_seq()));
        std::fs::create_dir_all(&dir).unwrap();
        let port = free_port();

        for name in ["hostkey", "id"] {
            run(Command::new("ssh-keygen").args([
                "-q",
                "-t",
                "ed25519",
                "-N",
                "",
                "-f",
                dir.join(name).to_str().unwrap(),
            ]));
        }

        // `MaxSessions 1` is the entire point. The rest disables everything
        // that would need a human or root:
        //   UsePAM no                    - PAM needs privilege
        //   StrictModes no               - the temp dir is world-writable
        //   Password/KbdInteractive no   - key auth only, so nothing prompts
        // Forward the test runner's PATH so Nix devShell tools (tmux, fd, rg,
        // zsh) remain reachable inside non-interactive SSH sessions, where
        // sshd otherwise resets PATH to /usr/bin:/bin.
        let set_env_path = std::env::var("PATH")
            .ok()
            .filter(|p| !p.is_empty())
            .map(|p| format!("SetEnv \"PATH={}\"\n", p.replace('"', "\\\"")))
            .unwrap_or_default();
        let config = format!(
            "Port {port}\n\
             ListenAddress 127.0.0.1\n\
             HostKey {host_key}\n\
             AuthorizedKeysFile {authorized_keys}\n\
             PidFile {pid_file}\n\
             MaxSessions 1\n\
             UsePAM no\n\
             StrictModes no\n\
             PasswordAuthentication no\n\
             KbdInteractiveAuthentication no\n\
             AcceptEnv XDG_STATE_HOME\n\
             {set_env_path}",
            host_key = config_quote(dir.join("hostkey").to_str().unwrap()),
            authorized_keys = config_quote(dir.join("id.pub").to_str().unwrap()),
            pid_file = config_quote(dir.join("sshd.pid").to_str().unwrap()),
        );
        let config_path = dir.join("sshd_config");
        std::fs::write(&config_path, config).unwrap();

        // sshd refuses to start on a group- or world-readable key or config.
        for name in ["sshd_config", "id"] {
            run(Command::new("chmod").arg("600").arg(dir.join(name)));
        }

        run(Command::new(sshd_path())
            .arg("-f")
            .arg(&config_path)
            .arg("-E")
            .arg(dir.join("sshd.log")));

        // An `ssh` shim on PATH, so mule's local `ssh` lookup reaches
        // this daemon with the right key and port. mule must not learn about
        // test ports.
        let shim = dir.join("ssh");
        let state = format!("XDG_STATE_HOME={}", dir.join("state").display());
        let set_env = shell_quote(&format!("SetEnv {}", config_quote(&state)));
        let identity = shell_quote(dir.join("id").to_str().unwrap());
        std::fs::write(
            &shim,
            format!(
                "#!/bin/sh\n\
                 exec /usr/bin/ssh -F /dev/null -i {identity} \\\n\
                 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \\\n\
                 -o {set_env} -p {port} \"$@\"\n"
            ),
        )
        .unwrap();
        run(Command::new("chmod").arg("755").arg(&shim));

        let mut sshd = Self {
            socket: dir.join("mule.sock"),
            state_root: dir.join("state"),
            dir,
            port,
            pid: None,
        };
        sshd.pid = std::fs::read_to_string(sshd.dir.join("sshd.pid"))
            .ok()
            .and_then(|s| s.trim().parse().ok());
        sshd.await_ready();
        sshd
    }

    /// Block until the daemon answers, rather than sleeping a guessed interval.
    fn await_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if succeeds_until(&mut self.ssh_command(&["true"]), deadline) {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "sshd never became ready; log:\n{}",
                std::fs::read_to_string(self.dir.join("sshd.log")).unwrap_or_default()
            );
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    }

    /// `PATH` with the shim first, for spawning mule.
    pub fn path_env(&self) -> String {
        format!(
            "{}:{}",
            self.dir.display(),
            std::env::var("PATH").unwrap_or_default()
        )
    }

    fn ssh_command(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(self.dir.join("ssh"));
        cmd.arg("127.0.0.1").args(args).stdin(Stdio::null());
        cmd
    }

    /// A direct ssh call through the shim, on no particular control socket.
    pub fn ssh(&self, args: &[&str]) -> std::process::Output {
        self.ssh_command(args)
            .output()
            .expect("ssh shim failed to spawn")
    }

    pub fn cleanup_tmux(&self, name: &str) {
        // The last session can end before cleanup, leaving the socket file.
        // Query tmux before stopping it and check the conventional path.
        let script = format!(
            "p=$(tmux -L {name} display-message -p '#{{socket_path}}' 2>/dev/null); \
             tmux -L {name} kill-server 2>/dev/null; \
             for c in \"$p\" \"${{TMUX_TMPDIR:-/tmp}}/tmux-$(id -u)/\"{name}; do \
               [ -n \"$c\" ] && [ -S \"$c\" ] && rm -f \"$c\"; \
             done; exit 0",
            name = shell_quote(name)
        );
        match self.ssh_command(&[&script]).output() {
            Ok(out) if out.status.success() => {}
            Ok(out) => eprintln!(
                "tmux cleanup failed for {name}: {}",
                String::from_utf8_lossy(&out.stderr)
            ),
            Err(err) => eprintln!("tmux cleanup failed for {name}: {err}"),
        }
    }

    /// A call multiplexed over `socket`.
    pub fn ssh_via(&self, socket: &Path, args: &[&str]) -> std::process::Output {
        Command::new(self.dir.join("ssh"))
            .arg("-S")
            .arg(socket)
            .args(["-o", "BatchMode=yes"])
            .arg("127.0.0.1")
            .args(args)
            .stdin(Stdio::null())
            .output()
            .expect("ssh shim failed to spawn")
    }

    /// Does a `true` multiplexed over `socket` succeed within `limit`, with
    /// no fallback? `ssh_via` is no oracle for a session: when the master
    /// refuses the channel, ssh prints `Session open refused by peer` and
    /// opens a fresh authenticated connection with a cap of its own, so it
    /// returned 0 with the master's only session held (review, 2026-11-22).
    /// `ProxyCommand=false` makes that fallback fail instead (255 while held,
    /// 0 once free, measured), and `limit` bounds a stopped master.
    pub fn mux_true(&self, socket: &Path, limit: Duration) -> bool {
        succeeds_until(
            Command::new(self.dir.join("ssh"))
                .arg("-S")
                .arg(socket)
                .args(["-o", "BatchMode=yes", "-o", "ProxyCommand=/usr/bin/false"])
                .args(["127.0.0.1", "true"]),
            Instant::now() + limit,
        )
    }

    /// Open a control master on `socket` and wait for it to answer.
    pub fn open_master(&self, socket: &Path) -> Master {
        self.open_master_with(socket, &[])
    }

    /// [`Sshd::open_master`] with extra ssh options, e.g. the
    /// `StreamLocalBindUnlink=yes` that `mule`'s printed master command sets.
    pub fn open_master_with(&self, socket: &Path, extra: &[&str]) -> Master {
        run(Command::new(self.dir.join("ssh"))
            .args(["-M", "-N", "-f", "-S"])
            .arg(socket)
            .args(extra)
            .arg("127.0.0.1"));
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !self.master_alive(socket) {
            assert!(std::time::Instant::now() < deadline, "master never came up");
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        Master {
            ssh: self.dir.join("ssh"),
            socket: socket.to_owned(),
        }
    }

    /// `ssh -O check`: the one probe that opens no session channel.
    pub fn master_alive(&self, socket: &Path) -> bool {
        self.master_check(socket).is_ok_and(|o| o.status.success())
    }

    fn master_check(&self, socket: &Path) -> std::io::Result<std::process::Output> {
        Command::new(self.dir.join("ssh"))
            .arg("-S")
            .arg(socket)
            .args(["-O", "check", "127.0.0.1"])
            .output()
    }

    pub fn master_pid(&self) -> i32 {
        let out = self.master_check(&self.socket).expect("spawn ssh -O check");
        let text = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "ssh -O check: {text}");
        text.split_once("pid=")
            .and_then(|(_, rest)| rest.split_once(')'))
            .and_then(|(pid, _)| pid.trim().parse().ok())
            .unwrap_or_else(|| panic!("no master pid in {text:?}"))
    }

    /// A mule config naming this daemon, with a private tmux server.
    pub fn write_config(&self, tmux_socket: &str) -> PathBuf {
        let path = self.dir.join("config.toml");
        std::fs::write(
            &path,
            format!(
                "[hosts.live]\n\
                 target = \"127.0.0.1\"\n\
                 socket = \"{}\"\n\
                 tmux_socket = \"{tmux_socket}\"\n",
                self.socket.display()
            ),
        )
        .unwrap();
        path
    }

    /// Run the mule binary under test against this daemon.
    pub fn mule(&self, config: &Path, args: &[&str]) -> std::process::Output {
        Command::new(env!("CARGO_BIN_EXE_mule"))
            .arg("--config")
            .arg(config)
            .args(args)
            .env("PATH", self.path_env())
            .env("XDG_STATE_HOME", &self.state_root)
            .stdin(Stdio::null())
            .output()
            .expect("mule failed to spawn")
    }
}

impl Drop for Sshd {
    fn drop(&mut self) {
        if let Some(pid) = self.pid {
            let _ = Command::new("kill").arg(pid.to_string()).output();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn next_seq() -> u32 {
    use std::sync::atomic::{AtomicU32, Ordering};
    static SEQ: AtomicU32 = AtomicU32::new(0);
    SEQ.fetch_add(1, Ordering::Relaxed)
}

/// Skip the calling test with a printed reason, when the layer cannot run.
#[macro_export]
macro_rules! require_sshd {
    () => {
        if let Some(reason) = $crate::common::sshd::unavailable() {
            eprintln!("skipping local-sshd test: {reason}");
            return;
        }
    };
}
