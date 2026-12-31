//! `mule host list`, and the master-detection seam beneath it.
//!
//! Test layer 1: no network, no ssh, no tmux.

mod common;

use common::local::{isolate_state, scratch};
use mule::config::Config;
use mule::transport::{Fake, Transport};

#[test]
fn host_list_json_escapes_every_free_text_field() {
    // Host names now have a filename-component grammar, so the free-text
    // target and socket fields carry the hostile JSON characters.
    let dir = std::env::temp_dir().join(format!("mule-host-json-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let config = dir.join("config.toml");
    std::fs::write(&config, "[hosts.safe-name]\ntarget = \"quote\\\" slash\\\\ newline\\n tab\\t control\\u0001 café\"\nsocket = \"/tmp/quote\\\"-slash\\\\-newline\\n-tab\\t-control\\u0001-café.sock\"\n").unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_mule"))
        .arg("--config")
        .arg(&config)
        .args(["host", "list", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("host list must emit valid JSON");
    let host = &value["items"][0];
    assert_eq!(host["name"], "safe-name");
    assert_eq!(
        host["target"],
        "quote\" slash\\ newline\n tab\t control\u{1} café"
    );
    assert_eq!(
        host["socket"],
        "/tmp/quote\"-slash\\-newline\n-tab\t-control\u{1}-café.sock"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn master_detection_is_a_separate_method_from_run() {
    // The exemption of `ssh -O check` from the ticket lock is only structural
    // if it is a different method. If someone ever routes master detection
    // through `run`, this fails: `run` records scripts, `master_alive` must not.
    let cfg = Config::parse("[hosts.dev]\n").unwrap();
    let host = cfg.host(None).unwrap();
    let fake = Fake::new();

    assert!(fake.master_alive(host));
    assert!(
        fake.scripts().is_empty(),
        "master_alive must not issue a script: it is the one call that takes \
         no session channel and no lock"
    );
}

#[test]
fn a_down_master_is_reported_not_fatal() {
    // "Which hosts can I use right now" is the question this verb answers, so a
    // down master is information and the verb still exits 0. Every other verb
    // treats it as exit 3.
    let dir = scratch("host-down");
    let cfg = Config::parse(&format!(
        "[hosts.a]\nsocket = {:?}\n[hosts.b]\nsocket = {:?}\n",
        dir.join("a.sock"),
        dir.join("b.sock")
    ))
    .unwrap();
    let fake = Fake::no_master();
    assert!(mule::cli::host_list(&cfg, &fake, false).is_ok());
    assert!(mule::cli::host_list(&cfg, &fake, true).is_ok());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn every_configured_host_is_probed() {
    struct Counting(std::sync::atomic::AtomicUsize);
    impl Transport for Counting {
        fn run_unlocked(
            &self,
            _h: &mule::config::Host,
            _s: &str,
        ) -> anyhow::Result<mule::transport::Output> {
            panic!("host list must not run scripts");
        }
        fn mux_op(
            &self,
            _h: &mule::config::Host,
            _op: mule::transport::MuxOp,
        ) -> anyhow::Result<mule::transport::Output> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(mule::transport::Output::ok(""))
        }
    }

    let cfg = Config::parse("[hosts.a]\n[hosts.b]\n[hosts.c]\n").unwrap();
    let t = Counting(Default::default());
    mule::cli::host_list(&cfg, &t, false).unwrap();
    assert_eq!(t.0.into_inner(), 3);
}

/// Answers a check only once `want` checks are in flight, so a caller that
/// asks one host at a time never gets the first answer.
struct AllAtOnce {
    want: usize,
    seen: std::sync::Mutex<usize>,
    arrived: std::sync::Condvar,
}

impl Transport for AllAtOnce {
    fn run_unlocked(
        &self,
        _h: &mule::config::Host,
        _s: &str,
    ) -> anyhow::Result<mule::transport::Output> {
        panic!("host list must not run scripts");
    }
    fn mux_op(
        &self,
        host: &mule::config::Host,
        _op: mule::transport::MuxOp,
    ) -> anyhow::Result<mule::transport::Output> {
        let mut seen = self.seen.lock().unwrap();
        *seen += 1;
        self.arrived.notify_all();
        let (_seen, wait) = self
            .arrived
            .wait_timeout_while(seen, std::time::Duration::from_secs(20), |seen| {
                *seen < self.want
            })
            .unwrap();
        assert!(!wait.timed_out(), "{} was checked alone", host.name);
        Ok(mule::transport::Output::ok(""))
    }
}

#[test]
fn host_list_checks_every_master_at_once() {
    let config: String = (0..8).map(|i| format!("[hosts.h{i}]\n")).collect();
    let cfg = Config::parse(&config).unwrap();
    let t = AllAtOnce {
        want: 8,
        seen: Default::default(),
        arrived: Default::default(),
    };
    mule::cli::host_list(&cfg, &t, true).unwrap();
}

#[test]
fn host_list_keeps_config_order_with_mixed_masters() {
    use std::os::unix::fs::PermissionsExt;
    let dir = std::env::temp_dir().join(format!("mule-host-order-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    // The earlier a host is in the config, the later its check answers; odd
    // hosts have no master.
    let ssh = dir.join("ssh");
    std::fs::write(
        &ssh,
        "#!/bin/sh\ncase \" $* \" in\n*' h0 '*) sleep 0.4;; *' h1 '*) sleep 0.3; exit 255;;\n\
         *' h2 '*) sleep 0.2;; *' h3 '*) exit 255;;\nesac\n",
    )
    .unwrap();
    std::fs::set_permissions(&ssh, std::fs::Permissions::from_mode(0o755)).unwrap();
    let config = dir.join("config.toml");
    let hosts: String = (0..4)
        .map(|i| format!("[hosts.h{i}]\nsocket = \"{}/h{i}.sock\"\n", dir.display()))
        .collect();
    std::fs::write(&config, hosts).unwrap();

    let output = std::process::Command::new(env!("CARGO_BIN_EXE_mule"))
        .arg("--config")
        .arg(&config)
        .args(["host", "list", "--json"])
        .env("PATH", format!("{}:/usr/bin:/bin", dir.display()))
        .output()
        .unwrap();
    std::fs::remove_dir_all(&dir).ok();
    assert!(output.status.success());
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let got: Vec<_> = value["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| (h["name"].as_str().unwrap(), h["master"].as_bool().unwrap()))
        .collect();
    assert_eq!(
        got,
        [("h0", true), ("h1", false), ("h2", true), ("h3", false)]
    );
}

#[test]
fn fake_replays_queued_outputs_in_order() {
    isolate_state();
    // The queue is how later tasks assert multi-round-trip flows (tail, ls).
    use mule::transport::Output;
    let cfg = Config::parse("[hosts.dev]\n").unwrap();
    let host = cfg.host(None).unwrap();
    let fake = Fake::new();
    fake.push(Output::ok("first")).push(Output::fail(7, "boom"));

    assert_eq!(fake.run(host, "s1").unwrap().text(), "first");
    let second = fake.run(host, "s2").unwrap();
    assert_eq!(second.code, 7);
    assert_eq!(second.stderr, "boom");
    // Past the queue, a Fake yields empty successes rather than blocking.
    assert_eq!(fake.run(host, "s3").unwrap().code, 0);
    assert_eq!(fake.scripts(), vec!["s1", "s2", "s3"]);
}

#[test]
fn stdout_survives_invalid_utf8() {
    isolate_state();
    // The probe reply carries LOG BYTES in `stdout`, so a job emitting a
    // tarball or invalid UTF-8 must round-trip exactly. An earlier version ran
    // `String::from_utf8_lossy` here and silently substituted replacement
    // characters, corrupting the one artifact the design calls the truth.
    use mule::transport::Output;

    let raw: Vec<u8> = vec![0x00, 0xff, 0xfe, b'h', b'i', 0x80, 0x0a];
    let cfg = Config::parse("[hosts.dev]\n").unwrap();
    let host = cfg.host(None).unwrap();
    let fake = Fake::new();
    fake.push(Output::ok(raw.clone()));

    let got = fake.run(host, "cat some.tar").unwrap().stdout;
    assert_eq!(got, raw, "log bytes must survive verbatim");
}

#[test]
fn every_ssh_invocation_is_incapable_of_prompting() {
    // `BatchMode=yes` gags ssh's OWN prompts but not a `ProxyCommand`, which is
    // a separate program with its own terminal. A site wrapper that performs
    // 2FA (`ProxyCommand 2fa-proxy ...`, as a devserver often sets)
    // will prompt regardless -- so a mule call against a host whose master died
    // could spawn a passcode prompt into the caller's terminal, with nothing
    // naming which invocation was asking.
    //
    // Asserted on the argv rather than by running ssh, because the failure is
    // the presence of a capability, and a passing run proves only that this
    // particular host had no proxy configured.
    let cfg = Config::parse("[hosts.dev]\ntarget = \"h\"\nsocket = \"/tmp/x.sock\"\n").unwrap();
    let host = cfg.host(None).unwrap();

    for args in [
        mule::transport::probe_args(host),
        mule::transport::run_args(host, "echo hi"),
    ] {
        let flat = args.join(" ");
        assert!(flat.contains("BatchMode=yes"), "{flat}");
        // Never create a master as a side effect: mule requires one to exist
        // and refuses otherwise, so creating one here would be both a surprise
        // and the thing that needs 2FA.
        assert!(flat.contains("ControlMaster=no"), "{flat}");
        // Safe because mule only multiplexes over an EXISTING master: the
        // socket is already connected, so no proxy is needed to reach the host.
        // The user's hand-opened master keeps its own ProxyCommand, which is
        // where 2FA belongs -- once per ControlPersist window, deliberately.
        // `/usr/bin/false`, not `none`: `none` let ssh's fallback after a
        // refused session dial the host directly and run the script outside
        // the master (layer 3 proves the fail-closed half).
        assert!(flat.contains("ProxyCommand=/usr/bin/false"), "{flat}");
        assert!(!flat.contains("ProxyCommand=none"), "{flat}");
    }
}

/// Every human table mule prints has a header and aligned columns.
///
/// `host list` had neither: it printed bare rows, so a reader had to know that
/// the second field was master state and the fourth a socket path. And
/// `host info` printed a FIXED-WIDTH header over unpadded rows, so the two
/// disagreed about where each column began as soon as a value was wider than
/// its title -- which is every real hostname.
///
/// `mule ls` had already solved this with one width-measuring renderer. This
/// asserts the other two use it too.
#[test]
fn human_tables_have_a_header_with_aligned_columns() {
    let dir = std::env::temp_dir().join(format!("mule-table-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let config = dir.join("config.toml");
    // A short name beside a long one: the long row is what exposes a
    // fixed-width header.
    std::fs::write(
        &config,
        format!(
            "[hosts.a]\ntarget = \"short\"\nsocket = {:?}\n\
             [hosts.a-much-longer-name]\ntarget = \"a-considerably-longer-target\"\nsocket = {:?}\n",
            dir.join("a.sock"), dir.join("long.sock")
        ),
    )
    .unwrap();

    // Start of each whitespace-separated column, so a header and a row can be
    // compared without knowing the widths.
    fn starts(line: &str) -> Vec<usize> {
        line.char_indices()
            .filter(|(i, c)| *c != ' ' && (*i == 0 || line.as_bytes()[i - 1] == b' '))
            .map(|(i, _)| i)
            .collect()
    }

    for verb in [["host", "list"], ["host", "info"]] {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_mule"))
            .arg("--config")
            .arg(&config)
            .args(verb)
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&out.stdout);
        let mut lines = text.lines().filter(|l| !l.trim().is_empty());

        let header = lines
            .next()
            .unwrap_or_else(|| panic!("{verb:?} printed no header"));
        assert!(
            header.starts_with("NAME"),
            "{verb:?} must lead with a NAME column: {header:?}"
        );
        for column in ["MASTER", "TARGET"] {
            assert!(
                header.contains(column),
                "{verb:?} header must name {column}: {header:?}"
            );
        }

        let want = starts(header);
        let rows: Vec<_> = lines.collect();
        assert_eq!(rows.len(), 2, "{verb:?}: {text}");
        for row in rows {
            assert_eq!(
                starts(row),
                want,
                "{verb:?} column starts must match the header\n  header: {header:?}\n  row:    {row:?}"
            );
        }
    }

    std::fs::remove_dir_all(&dir).ok();
}

/// A next-step hint offers the surface the caller actually used.
///
/// `host list` hardcoded `--json`, so a human who had just read a table was
/// told to run the machine format. The verb is the same either way; only the
/// rendering differs, and the hint should follow the caller.
#[test]
fn the_host_list_hint_matches_the_callers_surface() {
    let dir = std::env::temp_dir().join(format!("mule-hint-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let config = dir.join("config.toml");
    std::fs::write(&config, "[hosts.dev]\ntarget = \"h\"\n").unwrap();

    let run = |args: &[&str]| -> String {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_mule"))
            .arg("--config")
            .arg(&config)
            .args(args)
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stderr).into_owned()
    };

    let table = run(&["host", "list"]);
    assert!(
        table.contains("next: mule host info for"),
        "a table reader gets the table form: {table:?}"
    );

    let json = run(&["host", "list", "--json"]);
    assert!(
        json.contains("next: mule host info --json for"),
        "a JSON reader gets the JSON form: {json:?}"
    );

    // --quiet still silences both.
    assert!(
        !run(&["--quiet", "host", "list"]).contains("next:"),
        "--quiet must suppress the hint"
    );

    std::fs::remove_dir_all(&dir).ok();
}

fn run_empty(args: &[&str]) -> std::process::Output {
    let dir = std::env::temp_dir().join(format!(
        "mule-empty-{}-{}",
        std::process::id(),
        args.join("_").replace(['-', ' '], "")
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let config = dir.join("config.toml");
    std::fs::write(&config, "# no hosts\n").unwrap();
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_mule"))
        .arg("--config")
        .arg(&config)
        .args(args)
        .output()
        .unwrap();
    let _ = std::fs::remove_dir_all(dir);
    out
}

#[test]
fn empty_config_lists_nothing_and_exits_zero() {
    let out = run_empty(&["host", "list"]);
    assert!(out.status.success());
    assert!(out.stdout.is_empty());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("next: no hosts configured"), "{err}");

    let out = run_empty(&["--quiet", "host", "list"]);
    assert!(out.status.success());
    assert!(out.stdout.is_empty());
    assert!(
        out.stderr.is_empty(),
        "--quiet must suppress empty hint: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let out = run_empty(&["host", "list", "--json"]);
    assert!(out.status.success());
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        r#"{"count":0,"items":[]}"#
    );
}

#[test]
fn empty_config_ls_and_key_prefix_fail_closed() {
    for args in [
        &["ls"][..],
        &["ls", "--json", "--key-prefix", "mu."][..],
        &["--quiet", "ls", "--json", "--key-prefix", "mu."][..],
    ] {
        let out = run_empty(args);
        assert_eq!(out.status.code(), Some(1), "{args:?}");
        assert!(out.stdout.is_empty(), "{args:?}");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains("no hosts configured"), "{args:?}: {err}");
    }
}

#[test]
fn empty_config_host_info_is_empty_but_named_host_is_unknown() {
    let out = run_empty(&["host", "info"]);
    assert!(out.status.success());
    assert!(out.stdout.is_empty());
    assert!(out.stderr.is_empty());
    let out = run_empty(&["host", "info", "--json"]);
    assert!(out.status.success());
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        r#"{"count":0,"items":[]}"#
    );
    for args in [
        &["host", "info", "--host", "dev"][..],
        &["host", "info", "--host", "dev", "--json"][..],
    ] {
        let out = run_empty(args);
        assert_eq!(out.status.code(), Some(1), "{args:?}");
        assert!(out.stdout.is_empty(), "{args:?}");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            err.contains("unknown host \"dev\"; no hosts configured"),
            "{args:?}: {err}"
        );
        assert!(err.contains("config.toml"), "{args:?}: {err}");
    }
}

#[test]
fn default_config_missing_seeds_then_empty_lists_zero() {
    let dir = std::env::temp_dir().join(format!("mule-default-cfg-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let seeded = dir.join("mule").join("config.toml");

    // First run without --config: seeds template and exits 1.
    let first = std::process::Command::new(env!("CARGO_BIN_EXE_mule"))
        .env("XDG_CONFIG_HOME", &dir)
        .args(["host", "list", "--json"])
        .output()
        .unwrap();
    assert_eq!(first.status.code(), Some(1));
    assert!(first.stdout.is_empty());
    assert!(seeded.exists(), "expected template at {}", seeded.display());
    let err = String::from_utf8_lossy(&first.stderr);
    assert!(err.contains("no hosts configured yet"), "{err}");

    // Second run against the seeded empty template: succeeds with empty JSON.
    let second = std::process::Command::new(env!("CARGO_BIN_EXE_mule"))
        .env("XDG_CONFIG_HOME", &dir)
        .args(["host", "list", "--json"])
        .output()
        .unwrap();
    assert!(second.status.success());
    assert_eq!(
        String::from_utf8_lossy(&second.stdout).trim(),
        r#"{"count":0,"items":[]}"#
    );

    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn empty_lease_config_snapshot_is_rejected() {
    for snapshot in ["", "# empty\n"] {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_mule"))
            .env("MULE_LEASE_CONFIG", snapshot)
            .args(["--lease-config-env", "host", "list", "--json"])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(1), "snapshot={snapshot:?}");
        assert!(out.stdout.is_empty());
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            err.contains("invalid plugin lease configuration snapshot"),
            "{err}"
        );
    }
}

#[cfg(unix)]
#[test]
fn closed_pipes_never_panic_on_host_list_or_info() {
    use std::os::fd::FromRawFd;
    use std::process::Stdio;

    fn closed_write_end() -> Stdio {
        let mut fds = [0; 2];
        assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
        unsafe {
            libc::close(fds[0]);
            Stdio::from_raw_fd(fds[1])
        }
    }

    let dir = std::env::temp_dir().join(format!("mule-epipe-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let empty_cfg = dir.join("empty.toml");
    let one_cfg = dir.join("one.toml");
    std::fs::write(&empty_cfg, "# no hosts\n").unwrap();
    std::fs::write(
        &one_cfg,
        "[hosts.dev]\ntarget = \"dev\"\nsocket = \"/nonexistent/mule-epipe.sock\"\n",
    )
    .unwrap();

    // Closed stdout on JSON listings: clean exit 1 (never 101 panic).
    for (cfg, args) in [
        (&empty_cfg, &["host", "list", "--json"][..]),
        (&empty_cfg, &["host", "info", "--json"][..]),
        (&one_cfg, &["host", "list", "--json"][..]),
    ] {
        let status = std::process::Command::new(env!("CARGO_BIN_EXE_mule"))
            .arg("--config")
            .arg(cfg)
            .args(args)
            .stdout(closed_write_end())
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(1), "closed stdout {args:?}");
    }

    // Closed stderr on hints/remedies: clean exit 0 (never 101 panic).
    for (cfg, args) in [
        (&empty_cfg, &["host", "list"][..]),
        (&empty_cfg, &["host", "list", "--json"][..]),
        (&one_cfg, &["host", "list"][..]),
        (&one_cfg, &["host", "list", "--json"][..]),
    ] {
        let status = std::process::Command::new(env!("CARGO_BIN_EXE_mule"))
            .arg("--config")
            .arg(cfg)
            .args(args)
            .stdout(Stdio::null())
            .stderr(closed_write_end())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(0), "closed stderr {args:?}");
    }

    let _ = std::fs::remove_dir_all(dir);
}
