//! `mu3-plugin-mule` over its one-shot stdio protocol (mu3 clean-slate plugin
//! protocol v1). `mule` itself is replaced by a shell shim that runs the
//! remote script on THIS machine, so the git worktree, status and fetch paths
//! run real git against real directories; only ssh is absent. The last test
//! registers the built plugin with a real `mu3` binary: the one
//! `MULE_TEST_MU3=<path>` names, which must then work, or one on `PATH`.

mod common;

use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::{Value, json};

const PLUGIN: &str = env!("CARGO_BIN_EXE_mu3-plugin-mule");

/// Stands in for `mule`: `exec` runs the script locally (applying `--cwd`, the
/// strict-codes remap of a command's exit 3, split streams); `host info` prints
/// a canned row. `FAKE_MULE_MODE` injects mule's own failures.
const FAKE_MULE: &str = r#"#!/bin/sh
while [ $# -gt 0 ]; do case "$1" in --quiet) shift ;; --config) shift 2 ;; *) break ;; esac; done
verb=$1; shift
case "${FAKE_MULE_MODE:-ok}" in
  nomaster) echo "mule: no control master for box" >&2; echo "  run: ssh -MNf -S /tmp/box.sock box" >&2; exit 3 ;;
  unreachable) echo "mule: lost contact with box while waiting for the command: ssh: connect to host box port 22: Connection refused" >&2; exit 1 ;;
esac
case "$verb" in
  host)
    if [ "${FAKE_MULE_MODE:-ok}" = master_down ]; then
      echo '{"items":[{"name":"box","target":"box","master":false,"os":"unknown","arch":"unknown","cores":null,"ram_gb":null,"tmux":null,"gpu":"unknown","socket":"/tmp/box.sock","remedy":"run: ssh -MNf -S /tmp/box.sock box"}],"count":1}'
    elif [ "${FAKE_MULE_MODE:-ok}" = no_tmux ]; then
      echo '{"items":[{"name":"box","target":"box","master":true,"os":"linux","arch":"x86_64","cores":4,"ram_gb":8,"tmux":false,"gpu":"none","socket":"/tmp/box.sock","remedy":""}],"count":1}'
    else
      echo '{"items":[{"name":"box","target":"box","master":true,"os":"linux","arch":"x86_64","cores":4,"ram_gb":8,"tmux":true,"gpu":"none","socket":"/tmp/box.sock","remedy":""}],"count":1}'
    fi ;;
  exec)
    cwd=
    while [ $# -gt 0 ]; do case "$1" in
      --host|--max-secs) shift 2 ;; --cwd) cwd=$2; shift 2 ;;
      --no-detach|--strict-codes) shift ;; --) shift; break ;;
      *) echo "fake mule: unexpected arg $1" >&2; exit 2 ;; esac; done
    [ -z "$cwd" ] || cd "$cwd" || { echo "mule: cannot cd to $cwd" >&2; exit 1; }
    if [ -x "$HOME/git" ]; then
      MULE_TEST_GIT=$(command -v git)
      export MULE_TEST_GIT PATH="$HOME:$PATH"
    fi
    out=$(mktemp); err=$(mktemp)
    sh -c "$1" >"$out" 2>"$err"; rc=$?
    if [ $rc = 3 ]; then echo "mule: command exited 3 (remapped to 8)" >&2; rc=8; fi
    cat "$err" >&2; cat "$out"; rm -f "$out" "$err"
    exit $rc ;;
  *) echo "fake mule: unexpected verb $verb" >&2; exit 2 ;;
esac
"#;

static SEQ: AtomicU64 = AtomicU64::new(0);

struct Fx {
    root: PathBuf,
}

impl Drop for Fx {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

struct Out {
    /// The single response line, if any.
    reply: Option<Value>,
    lines: usize,
    code: Option<i32>,
    stderr: String,
}

impl Fx {
    fn new() -> Self {
        let root = std::fs::canonicalize(std::env::temp_dir())
            .unwrap()
            .join(format!(
                "mu3pm-{}-{}",
                std::process::id(),
                SEQ.fetch_add(1, Ordering::SeqCst)
            ));
        std::fs::create_dir_all(root.join("work")).unwrap();
        let fx = Self { root };
        std::fs::write(
            fx.config(),
            "[hosts.box]\ntarget = \"box\"\nsocket = \"/tmp/mu3pm-box.sock\"\n",
        )
        .unwrap();
        std::fs::write(fx.root.join("mule"), FAKE_MULE).unwrap();
        std::fs::set_permissions(fx.root.join("mule"), std::fs::Permissions::from_mode(0o755))
            .unwrap();
        fx
    }

    fn config(&self) -> PathBuf {
        self.root.join("config.toml")
    }

    fn ledger(&self, id: &str) -> PathBuf {
        self.root
            .join("state/mu3-effects")
            .join(format!("{id}.json"))
    }

    fn work(&self) -> PathBuf {
        self.root.join("work")
    }

    /// Inject a diagnostic from the worktree-root lookup, leaving other git calls real.
    fn shim_git_top_level(&self, diagnostic: &str) {
        let shim = self.root.join("git");
        std::fs::write(
            &shim,
            format!(
                r#"#!/bin/sh
case "$*" in
  *' rev-parse --show-toplevel') {diagnostic} ;;
esac
exec "$MULE_TEST_GIT" "$@"
"#
            ),
        )
        .unwrap();
        std::fs::set_permissions(shim, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    /// Run the plugin once with `line` on stdin.
    fn raw(&self, mode: &str, line: &str) -> Out {
        let mut child = Command::new(PLUGIN)
            .arg("--config")
            .arg(self.config())
            .arg("--mule")
            .arg(self.root.join("mule"))
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("HOME", &self.root)
            .env("MULE_STATE_DIR", self.root.join("state"))
            .env("FAKE_MULE_MODE", mode)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        writeln!(stdin, "{line}").unwrap();
        drop(stdin);
        let out = child.wait_with_output().unwrap();
        let text = String::from_utf8(out.stdout).unwrap();
        Out {
            reply: text
                .lines()
                .next()
                .map(|l| serde_json::from_str(l).expect("stdout line is JSON")),
            lines: text.lines().count(),
            code: out.status.code(),
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        }
    }

    fn rpc(&self, mode: &str, method: &str, params: Value) -> Out {
        let req = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        self.raw(mode, &req.to_string())
    }

    /// A successful call: exactly one line, exit 0, a `result`.
    fn ok(&self, method: &str, params: Value) -> Value {
        let o = self.rpc("ok", method, params);
        assert_eq!((o.code, o.lines), (Some(0), 1), "{method}: {}", o.stderr);
        let r = o.reply.unwrap();
        assert_eq!(r["id"], 1);
        assert!(r.get("error").is_none(), "{method}: {r}");
        r["result"].clone()
    }

    /// A failed call: exactly one line, exit 0, an `error`.
    fn err(&self, mode: &str, method: &str, params: Value) -> Value {
        let o = self.rpc(mode, method, params);
        assert_eq!((o.code, o.lines), (Some(0), 1), "{method}: {}", o.stderr);
        let r = o.reply.unwrap();
        assert_eq!(r["jsonrpc"], "2.0");
        assert!(r.get("result").is_none(), "{method}: {r}");
        r["error"].clone()
    }
}

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.com",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "init.defaultBranch=main",
            "-C",
        ])
        .arg(dir)
        .args(args)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_SYSTEM", "/dev/null")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().to_string()
}

/// A repo with one commit per entry of `files`; returns (dir, head sha).
fn repo(parent: &Path, name: &str, files: &[(&str, &str)]) -> (PathBuf, String) {
    let dir = parent.join(name);
    std::fs::create_dir_all(&dir).unwrap();
    git(&dir, &["init", "-q"]);
    for (f, body) in files {
        std::fs::write(dir.join(f), body).unwrap();
        git(&dir, &["add", "."]);
        git(&dir, &["commit", "-q", "-m", f]);
    }
    let head = git(&dir, &["rev-parse", "HEAD"]);
    (dir, head)
}

// --- protocol ---------------------------------------------------------------

#[test]
fn hello_reports_protocol_1_and_the_three_seams() {
    let fx = Fx::new();
    let r = fx.ok("plugin.hello", json!({}));
    assert_eq!(r["protocol"], 1);
    assert_eq!(r["name"], "mule");
    assert_eq!(r["version"], env!("CARGO_PKG_VERSION"));
    let seams = r["seams"].as_object().unwrap();
    assert_eq!(seams.len(), 3, "no run seam: {seams:?}");
    for s in ["host", "link", "workspace"] {
        assert_eq!(
            seams[s],
            json!({"harnesses": ["*"], "idempotent_effects": true})
        );
    }
}

#[test]
fn the_request_id_is_echoed_and_hello_needs_no_params() {
    let fx = Fx::new();
    let o = fx.raw(
        "ok",
        r#"{"jsonrpc":"2.0","id":"abc-9","method":"plugin.hello"}"#,
    );
    assert_eq!(o.code, Some(0));
    assert_eq!(o.reply.unwrap()["id"], "abc-9");
}

#[test]
fn malformed_requests_get_json_rpc_errors_and_exit_zero() {
    let fx = Fx::new();
    let code = |line: &str| {
        let o = fx.raw("ok", line);
        assert_eq!((o.code, o.lines), (Some(0), 1), "{line}");
        o.reply.unwrap()["error"]["code"].as_i64().unwrap()
    };
    assert_eq!(code("this is not json"), -32700);
    assert_eq!(code(r#"{"jsonrpc":"2.0","id":1}"#), -32600);
    assert_eq!(code(r#"{"id":1,"method":"plugin.hello"}"#), -32600);
    assert_eq!(
        code(r#"{"jsonrpc":"2.0","id":1,"method":"nope.nothing"}"#),
        -32601
    );
    // `run` is a seam this plugin does not serve.
    assert_eq!(
        code(r#"{"jsonrpc":"2.0","id":1,"method":"run.start","params":{}}"#),
        -32601
    );
    assert_eq!(
        code(r#"{"jsonrpc":"2.0","id":1,"method":"plugin.hello","params":[1]}"#),
        -32602
    );
    let o = fx.raw("ok", "");
    assert_eq!(o.reply.unwrap()["error"]["code"], -32700);
}

#[test]
fn invalid_params_are_rejected_before_anything_runs() {
    let fx = Fx::new();
    let sha = "a".repeat(40);
    let cases = [
        ("effect.reconcile", json!({})),
        ("effect.reconcile", json!({"effect_id": "../../etc/passwd"})),
        ("effect.reconcile", json!({"effect_id": 7})),
        ("workspace.status", json!({"host_ref": "box"})),
        (
            "workspace.prepare",
            json!({"effect_id": "e", "repo": "/r", "base_sha": "HEAD"}),
        ),
        (
            "workspace.prepare",
            json!({"effect_id": "e", "repo": "/r", "base_sha": sha, "branch": "-x"}),
        ),
        ("workspace.prepare", json!({"repo": "/r", "base_sha": sha})),
        ("workspace.remove", json!({"effect_id": "e"})),
        (
            "workspace.remove",
            json!({"effect_id": "e", "path": "/p", "force": "yes"}),
        ),
        (
            "link.fetch",
            json!({"host_ref": "box", "remote_repo": "/r", "local_repo": "/l",
            "rev": "HEAD", "target_ref": "refs/heads/main", "expected_sha": sha}),
        ),
        (
            "link.fetch",
            json!({"host_ref": "box", "remote_repo": "/r", "local_repo": "/l",
            "rev": "HEAD", "target_ref": "refs/mu3/x", "expected_sha": "HEAD"}),
        ),
        ("host.status", json!({})),
        ("link.check", json!({})),
    ];
    for (method, params) in cases {
        let e = fx.err("ok", method, params.clone());
        assert_eq!(e["code"], -32602, "{method} {params}: {e}");
    }
    // Nothing above may have created a ledger record.
    assert!(!fx.root.join("state").exists());
}

// --- effect ledger ----------------------------------------------------------

#[test]
fn reconcile_reads_the_ledger() {
    let fx = Fx::new();
    let state = |id: &str| fx.ok("effect.reconcile", json!({"effect_id": id}));
    // Never recorded: the plugin records `pending` before touching anything, so
    // this effect never started.
    assert_eq!(state("ghost")["state"], "not_applied");

    let dir = fx.root.join("state/mu3-effects");
    std::fs::create_dir_all(&dir).unwrap();
    let put = |id: &str, st: &str, result: Value| {
        let rec = json!({"effect_id": id, "method": "workspace.remove", "state": st,
            "host": "box", "params": {"path": "/x"}, "result": result});
        std::fs::write(dir.join(format!("{id}.json")), rec.to_string()).unwrap();
    };
    put("done", "applied", json!({"removed": true}));
    put("never", "not_applied", json!({}));
    let applied = state("done");
    assert_eq!(applied["state"], "applied");
    assert_eq!(applied["result"], json!({"removed": true}));
    assert_eq!(state("never")["state"], "not_applied");

    // pending with an unreachable host cannot be proven either way.
    put("stuck", "pending", Value::Null);
    let o = fx.rpc(
        "unreachable",
        "effect.reconcile",
        json!({"effect_id": "stuck"}),
    );
    assert_eq!(o.reply.unwrap()["result"]["state"], "unknown");

    // A corrupt record is not guessed at.
    std::fs::write(dir.join("bad.json"), "{nope").unwrap();
    assert_eq!(
        fx.err("ok", "effect.reconcile", json!({"effect_id": "bad"}))["code"],
        -32000
    );
}

// --- error code mapping -----------------------------------------------------

#[test]
fn unknown_host_profile_is_not_found() {
    let fx = Fx::new();
    for (method, params) in [
        ("host.status", json!({"host_ref": "nope"})),
        ("link.check", json!({"host_ref": "nope"})),
        (
            "workspace.status",
            json!({"host_ref": "nope", "path": "/p"}),
        ),
        (
            "workspace.prepare",
            json!({"effect_id": "e1", "host_ref": "nope", "repo": "/r",
            "base_sha": "b".repeat(40)}),
        ),
    ] {
        let e = fx.err("ok", method, params);
        assert_eq!(e["code"], -32003, "{method}: {e}");
        assert_eq!(e["data"]["kind"], "unknown_host");
    }
    // Refused before the write-ahead: an unknown host is no effect at all.
    assert!(!fx.ledger("e1").exists());
}

#[test]
fn a_config_with_no_hosts_is_unknown_host() {
    let fx = Fx::new();
    std::fs::write(fx.config(), "# no hosts\n").unwrap();
    for (method, params) in [
        ("host.status", json!({"host_ref": "box"})),
        ("link.check", json!({"host_ref": "box"})),
        ("workspace.status", json!({"path": "/p"})),
        (
            "workspace.prepare",
            json!({"effect_id": "e1", "host_ref": "box", "repo": "/r",
            "base_sha": "b".repeat(40)}),
        ),
        (
            "workspace.remove",
            json!({"effect_id": "e2", "host_ref": "box", "path": "/p"}),
        ),
        ("workspace.remove", json!({"effect_id": "e3", "path": "/p"})),
    ] {
        let e = fx.err("ok", method, params);
        assert_eq!(e["code"], -32003, "{method}: {e}");
        assert_eq!(e["data"]["kind"], "unknown_host", "{method}: {e}");
    }
    assert!(!fx.ledger("e1").exists());
    assert!(!fx.ledger("e2").exists());
    assert!(!fx.ledger("e3").exists());
}

#[test]
fn a_missing_config_is_not_found() {
    let fx = Fx::new();
    std::fs::remove_file(fx.config()).unwrap();
    let e = fx.err(
        "ok",
        "workspace.status",
        json!({"host_ref": "box", "path": "/p"}),
    );
    assert_eq!(e["code"], -32003);
    assert_eq!(e["data"]["kind"], "config_missing");
}

#[test]
fn a_missing_control_master_needs_a_human() {
    let fx = Fx::new();
    let e = fx.err(
        "nomaster",
        "workspace.status",
        json!({"host_ref": "box", "path": "/p"}),
    );
    assert_eq!(e["code"], -32002);
    assert_eq!(e["data"]["remedy"], "ssh -MNf -S /tmp/box.sock box");
}

#[test]
fn network_failure_is_host_unreachable() {
    let fx = Fx::new();
    let e = fx.err(
        "unreachable",
        "workspace.status",
        json!({"host_ref": "box", "path": "/p"}),
    );
    assert_eq!(e["code"], -32004);
}

#[test]
fn a_missing_worktree_is_worktree_gone() {
    let fx = Fx::new();
    let gone = fx.work().join("never-existed");
    let e = fx.err(
        "ok",
        "workspace.status",
        json!({"host_ref": "box", "path": gone}),
    );
    assert_eq!(e["code"], -32001);
    // A directory that exists but is not a worktree root is gone too.
    let plain = fx.work().join("plain");
    std::fs::create_dir_all(&plain).unwrap();
    let e = fx.err("ok", "workspace.status", json!({"path": plain}));
    assert_eq!(e["code"], -32001);
}

#[test]
fn a_path_below_a_regular_file_is_worktree_gone() {
    let fx = Fx::new();
    let file = fx.work().join("file");
    std::fs::write(&file, "").unwrap();
    let e = fx.err(
        "ok",
        "workspace.status",
        json!({"path": file.join("child")}),
    );
    assert_eq!(e["code"], -32001, "{e}");
}

#[test]
fn a_git_discovery_boundary_without_a_repo_is_worktree_gone() {
    let fx = Fx::new();
    fx.shim_git_top_level(
        r#"printf '%s\n' 'fatal: not a git repository (or any parent up to mount point /)' 'Stopping at filesystem boundary (GIT_DISCOVERY_ACROSS_FILESYSTEM not set).' >&2; exit 128"#,
    );
    let e = fx.err("ok", "workspace.status", json!({"path": fx.work()}));
    assert_eq!(e["code"], -32001, "{e}");
}

#[test]
fn a_git_warning_does_not_change_the_worktree_root() {
    let fx = Fx::new();
    let (path, head) = repo(&fx.work(), "proj", &[("a", "1")]);
    fx.shim_git_top_level("echo 'warning: worktree discovery warning' >&2");
    let status = fx.ok("workspace.status", json!({"path": path}));
    assert_eq!(status["head_sha"], head);
}

#[test]
fn a_broken_git_directory_is_an_inspection_error() {
    let fx = Fx::new();
    let path = fx.work().join("broken");
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join(".git"), "gitdir: nowhere\\n").unwrap();
    let e = fx.err("ok", "workspace.status", json!({"path": path}));
    assert_eq!(e["code"], -32000, "{e}");
}

#[test]
fn an_inaccessible_worktree_is_neither_gone_nor_removed() {
    let fx = Fx::new();
    let parent = fx.work().join("No such file or directory");
    let path = parent.join("tree");
    std::fs::create_dir_all(&path).unwrap();
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o000)).unwrap();
    // Root can traverse the directory despite the mode.
    let denied =
        std::fs::metadata(&path).is_err_and(|e| e.kind() == std::io::ErrorKind::PermissionDenied);
    let result = denied.then(|| {
        (
            fx.rpc("ok", "workspace.status", json!({"path": path})),
            fx.rpc(
                "ok",
                "workspace.remove",
                json!({"effect_id": "denied", "path": path}),
            ),
        )
    });
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700)).unwrap();
    if let Some((status, remove)) = result {
        let status = status.reply.unwrap();
        assert_eq!(status["error"]["code"], -32000, "{status}");
        let remove = remove.reply.unwrap();
        assert!(remove.get("error").is_some(), "{remove}");
        assert!(path.is_dir());
    }
}

// --- host / link ------------------------------------------------------------

#[test]
fn host_status_and_link_check_read_the_master_state() {
    let fx = Fx::new();
    let r = fx.ok("host.status", json!({"host_ref": "box"}));
    assert_eq!(r["state"], "ready");
    assert_eq!(r["meta"]["tmux"], true);
    let c = fx.ok("link.check", json!({"host_ref": "box"}));
    assert_eq!(c["ok"], true);
    assert!(c["latency_ms"].as_f64().unwrap() >= 0.0);

    let down = fx.rpc("master_down", "host.status", json!({"host_ref": "box"}));
    let down = down.reply.unwrap()["result"].clone();
    assert_eq!(down["state"], "degraded");
    assert_eq!(down["meta"]["remedy"], "run: ssh -MNf -S /tmp/box.sock box");
    let c = fx.rpc("master_down", "link.check", json!({"host_ref": "box"}));
    let c = c.reply.unwrap()["result"].clone();
    assert_eq!(c["ok"], false);
    assert!(c["detail"].as_str().unwrap().contains("ssh -MNf"));

    let t = fx.rpc("no_tmux", "host.status", json!({"host_ref": "box"}));
    assert_eq!(t.reply.unwrap()["result"]["state"], "degraded");
}

// --- workspace --------------------------------------------------------------

#[test]
fn workspace_lifecycle_is_idempotent_on_effect_id() {
    let fx = Fx::new();
    let (repo_dir, base) = repo(&fx.work(), "proj", &[("a.txt", "1")]);
    let prep = json!({"effect_id": "eff-1", "host_ref": "box",
        "repo": repo_dir, "base_sha": base});

    let r = fx.ok("workspace.prepare", prep.clone());
    let path = PathBuf::from(r["path"].as_str().unwrap());
    assert_eq!(r["branch"], "mu3/eff-1");
    assert_eq!(r["base_sha"], base);
    assert_eq!(path, fx.work().join(".mu3-worktrees/proj/eff-1"));
    assert_eq!(git(&path, &["rev-parse", "HEAD"]), base);
    assert_eq!(
        git(&path, &["symbolic-ref", "--short", "HEAD"]),
        "mu3/eff-1"
    );
    let led: Value = serde_json::from_slice(&std::fs::read(fx.ledger("eff-1")).unwrap()).unwrap();
    assert_eq!(led["state"], "applied");
    assert_eq!(led["result"]["path"], r["path"]);
    assert_eq!(
        fx.ok("effect.reconcile", json!({"effect_id": "eff-1"}))["state"],
        "applied"
    );

    // Same effect_id, same params: the recorded answer, nothing re-run.
    assert_eq!(fx.ok("workspace.prepare", prep.clone()), r);
    assert_eq!(
        git(&repo_dir, &["worktree", "list", "--porcelain"])
            .matches("worktree ")
            .count(),
        2
    );
    // Same effect_id, different params: refused, not silently re-used.
    let mut other = prep.clone();
    other["branch"] = json!("other");
    let e = fx.err("ok", "workspace.prepare", other);
    assert_eq!(e["code"], -32602);
    assert_eq!(e["data"]["kind"], "effect_id_reused");

    // status: clean, then dirty (tracked edit) and untracked files counted.
    let st = fx.ok("workspace.status", json!({"host_ref": "box", "path": path}));
    assert_eq!(st["head_sha"], base);
    assert_eq!(st["branch"], "mu3/eff-1");
    assert_eq!(st["detached"], false);
    assert_eq!(st["dirty"], false);
    assert_eq!(st["untracked_count"], 0);
    assert!(st["observed_at"].as_str().unwrap().ends_with('Z'));
    std::fs::write(path.join("a.txt"), "edited").unwrap();
    std::fs::write(path.join("new1"), "").unwrap();
    std::fs::write(path.join("new2"), "").unwrap();
    let st = fx.ok("workspace.status", json!({"path": path}));
    assert_eq!(st["dirty"], true);
    assert_eq!(st["untracked_count"], 2);
    // Untracked alone is not "dirty", but is counted.
    git(&path, &["checkout", "--", "a.txt"]);
    let st = fx.ok("workspace.status", json!({"path": path}));
    assert_eq!(
        (st["dirty"].clone(), st["untracked_count"].clone()),
        (json!(false), json!(2))
    );
    // A detached HEAD reports no branch.
    git(&path, &["checkout", "-q", "--detach"]);
    let st = fx.ok("workspace.status", json!({"path": path}));
    assert_eq!(
        (st["detached"].clone(), st["branch"].clone()),
        (json!(true), Value::Null)
    );
    git(&path, &["checkout", "-q", "mu3/eff-1"]);

    // remove: dirty (untracked) is refused without force, then goes with it.
    let rm = json!({"effect_id": "eff-2", "host_ref": "box", "path": path});
    let e = fx.err("ok", "workspace.remove", rm.clone());
    assert_eq!(e["data"]["kind"], "remove_failed", "{e}");
    assert!(path.exists());
    assert_eq!(
        fx.ok("effect.reconcile", json!({"effect_id": "eff-2"}))["state"],
        "not_applied"
    );
    // Seeing the original directory after losing contact cannot settle a
    // remove. Only its disappearance proves the intended state.
    let uncertain = json!({"effect_id": "eff-rm", "path": path, "force": true});
    assert!(
        fx.rpc("unreachable", "workspace.remove", uncertain)
            .reply
            .is_none()
    );
    assert_eq!(
        fx.ok("effect.reconcile", json!({"effect_id": "eff-rm"}))["state"],
        "unknown"
    );
    let mut forced = rm.clone();
    forced["force"] = json!(true);
    assert_eq!(
        fx.ok("workspace.remove", forced.clone()),
        json!({"removed": true})
    );
    assert!(!path.exists());
    assert_eq!(
        fx.ok("effect.reconcile", json!({"effect_id": "eff-rm"})),
        json!({"state": "applied", "result": {"removed": true}})
    );
    // The branch, and so the work, survives the worktree.
    assert_eq!(git(&repo_dir, &["rev-parse", "mu3/eff-1"]), base);
    // Idempotent: replay and reconcile both say applied.
    assert_eq!(fx.ok("workspace.remove", forced), json!({"removed": true}));
    assert_eq!(
        fx.ok("effect.reconcile", json!({"effect_id": "eff-2"}))["state"],
        "applied"
    );
    // And the worktree is now gone.
    let e = fx.err("ok", "workspace.status", json!({"path": path}));
    assert_eq!(e["code"], -32001);
    // A different effect removing an already-gone path is a no-op success.
    let again = fx.ok(
        "workspace.remove",
        json!({"effect_id": "eff-3", "path": path}),
    );
    assert_eq!(again, json!({"removed": true}));
}

#[test]
fn prepare_reports_a_missing_repo_or_commit_as_not_found() {
    let fx = Fx::new();
    let (repo_dir, _) = repo(&fx.work(), "proj", &[("a", "1")]);
    let e = fx.err(
        "ok",
        "workspace.prepare",
        json!({"effect_id": "e-norepo", "repo": fx.work().join("missing"), "base_sha": "c".repeat(40)}),
    );
    assert_eq!(e["code"], -32003);
    assert_eq!(e["data"]["kind"], "repo");
    let e = fx.err(
        "ok",
        "workspace.prepare",
        json!({"effect_id": "e-nosha", "repo": repo_dir, "base_sha": "c".repeat(40)}),
    );
    assert_eq!(e["code"], -32003);
    assert_eq!(e["data"]["kind"], "base_sha");
    // Both are definite: recorded as not applied, no worktree left behind.
    for id in ["e-norepo", "e-nosha"] {
        assert_eq!(
            fx.ok("effect.reconcile", json!({"effect_id": id}))["state"],
            "not_applied"
        );
    }
    assert!(!fx.work().join(".mu3-worktrees/proj").exists());
}

#[test]
fn remove_only_touches_worktrees_mu3_made() {
    let fx = Fx::new();
    let (repo_dir, _) = repo(&fx.work(), "proj", &[("a", "1")]);
    // The main worktree, and any path outside .mu3-worktrees, is refused.
    let e = fx.err(
        "ok",
        "workspace.remove",
        json!({"effect_id": "r1", "path": repo_dir}),
    );
    assert_eq!(e["data"]["kind"], "refused");
    assert!(repo_dir.join(".git").exists());
    let plain = fx.work().join(".mu3-worktrees/x/y");
    std::fs::create_dir_all(&plain).unwrap();
    let e = fx.err(
        "ok",
        "workspace.remove",
        json!({"effect_id": "r2", "path": plain}),
    );
    assert_eq!(e["data"]["kind"], "refused");
    assert!(plain.exists());
}

#[test]
fn an_unknown_outcome_sends_no_response_and_reconciles_later() {
    let fx = Fx::new();
    let (repo_dir, base) = repo(&fx.work(), "proj", &[("a", "1")]);
    let prep = json!({"effect_id": "eff-u", "host_ref": "box", "repo": repo_dir, "base_sha": base});

    // mule lost contact after dispatch: whether git ran is unknown, so the
    // plugin must NOT answer (mu3 reads an error response as "not applied").
    let o = fx.rpc("unreachable", "workspace.prepare", prep.clone());
    assert!(o.reply.is_none(), "no response line");
    assert_eq!(o.code, Some(70));
    assert!(o.stderr.contains("outcome unknown"), "{}", o.stderr);
    let led: Value = serde_json::from_slice(&std::fs::read(fx.ledger("eff-u")).unwrap()).unwrap();
    assert_eq!(led["state"], "unknown");
    // The remote is reachable, but the worktree could still be created later.
    let r = fx.ok("effect.reconcile", json!({"effect_id": "eff-u"}));
    assert_eq!(r["state"], "unknown");
    let led: Value = serde_json::from_slice(&std::fs::read(fx.ledger("eff-u")).unwrap()).unwrap();
    assert_eq!(led["state"], "unknown");

    // Same story, but the worktree did get made before contact was lost.
    let prep2 =
        json!({"effect_id": "eff-v", "host_ref": "box", "repo": repo_dir, "base_sha": base});
    let o = fx.rpc("unreachable", "workspace.prepare", prep2.clone());
    assert!(o.reply.is_none());
    let made = fx.ok(
        "workspace.prepare",
        json!({"effect_id": "eff-w", "repo": repo_dir, "base_sha": base}),
    );
    // eff-w is a different effect; rewrite its record as eff-v's to stand in for
    // "the worktree for eff-v exists".
    let v_path = fx.work().join(".mu3-worktrees/proj/eff-v");
    git(
        &repo_dir,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "mu3/eff-v",
            v_path.to_str().unwrap(),
            &base,
        ],
    );
    let r = fx.ok("effect.reconcile", json!({"effect_id": "eff-v"}));
    assert_eq!(r["state"], "applied");
    assert_eq!(r["result"]["path"], v_path.to_str().unwrap());
    assert_eq!(made["branch"], "mu3/eff-w");
    // Retrying the same effect_id now returns the recorded result.
    assert_eq!(
        fx.ok("workspace.prepare", prep2)["path"],
        v_path.to_str().unwrap()
    );
}

#[test]
fn a_missing_master_during_a_mutation_is_a_definite_refusal() {
    let fx = Fx::new();
    let (repo_dir, base) = repo(&fx.work(), "proj", &[("a", "1")]);
    let e = fx.err(
        "nomaster",
        "workspace.prepare",
        json!({"effect_id": "eff-m", "repo": repo_dir, "base_sha": base}),
    );
    assert_eq!(e["code"], -32002);
    assert_eq!(
        fx.ok("effect.reconcile", json!({"effect_id": "eff-m"}))["state"],
        "not_applied"
    );
}

// --- link.fetch -------------------------------------------------------------

#[test]
fn link_fetch_pins_the_remote_commit_under_the_target_ref() {
    let fx = Fx::new();
    let (remote, head1) = repo(&fx.work(), "remote", &[("a", "1"), ("b", "2")]);
    let local = fx.work().join("local");
    std::fs::create_dir_all(&local).unwrap();
    git(&local, &["init", "-q"]);
    let p = |rev: &str, expected: &str, target: &str| {
        json!({"host_ref": "box", "remote_repo": remote, "local_repo": local,
            "rev": rev, "target_ref": target, "expected_sha": expected})
    };

    let r = fx.ok("link.fetch", p("HEAD", &head1, "refs/mu3/run-1"));
    assert_eq!(r["fetched_sha"], head1);
    assert_eq!(git(&local, &["rev-parse", "refs/mu3/run-1"]), head1);
    git(&local, &["fsck", "--connectivity-only"]);
    // It wrote nothing else.
    assert_eq!(
        git(&local, &["for-each-ref", "--format=%(refname)"]),
        "refs/mu3/run-1"
    );

    // An incremental fetch: the local side already has the history below.
    std::fs::write(remote.join("c"), "3").unwrap();
    git(&remote, &["add", "."]);
    git(&remote, &["commit", "-q", "-m", "c"]);
    let head2 = git(&remote, &["rev-parse", "HEAD"]);
    let r = fx.ok("link.fetch", p("main", &head2, "refs/mu3/run-2"));
    assert_eq!(r["fetched_sha"], head2);
    assert_eq!(git(&local, &["rev-parse", "refs/mu3/run-2^"]), head1);

    // Already present locally: still checked against the remote, no transfer.
    let r = fx.ok("link.fetch", p(&head1, &head1, "refs/mu3/run-3"));
    assert_eq!(r["fetched_sha"], head1);

    // The remote moved on: refuse, and write nothing.
    let e = fx.err("ok", "link.fetch", p("HEAD", &head1, "refs/mu3/run-4"));
    assert_eq!(e["data"]["kind"], "sha_mismatch");
    assert_eq!(e["data"]["resolved"], head2);
    assert!(!git(&local, &["for-each-ref", "refs/mu3/run-4"]).contains("run-4"));

    let e = fx.err(
        "ok",
        "link.fetch",
        p("no-such-rev", &head1, "refs/mu3/run-5"),
    );
    assert_eq!(e["code"], -32003);
    let mut bad = p("HEAD", &head1, "refs/mu3/run-6");
    bad["remote_repo"] = json!(fx.work().join("nope"));
    assert_eq!(fx.err("ok", "link.fetch", bad)["code"], -32003);
    let mut bad = p("HEAD", &head1, "refs/mu3/run-7");
    bad["local_repo"] = json!(fx.work().join("not-a-repo"));
    assert_eq!(fx.err("ok", "link.fetch", bad)["code"], -32003);
    assert_eq!(
        fx.err(
            "unreachable",
            "link.fetch",
            p("HEAD", &head2, "refs/mu3/run-8")
        )["code"],
        -32004
    );
}

// --- the real mu3 ----------------------------------------------------------

#[test]
fn the_real_mu3_registers_the_plugin() {
    let asked = std::env::var_os("MULE_TEST_MU3").map(PathBuf::from);
    let strict = asked.is_some();
    let Some(mu3) = asked.or_else(|| common::local::path_executable("mu3")) else {
        eprintln!("skipping: mu3 is not on PATH and MULE_TEST_MU3 is unset");
        return;
    };
    // Asked for by MULE_TEST_MU3, so from here on nothing is a reason to skip.
    let mu3 =
        std::fs::canonicalize(&mu3).unwrap_or_else(|e| panic!("mu3 at {}: {e}", mu3.display()));
    let fx = Fx::new();
    let db = fx.root.join("mu3.db");
    let out = Command::new(&mu3)
        .args(["plugin", "add", "mule", "--db"])
        .arg(&db)
        .arg("--")
        .arg(PLUGIN)
        .output()
        .unwrap_or_else(|e| panic!("mu3 at {}: {e}", mu3.display()));
    let text = String::from_utf8_lossy(&out.stdout);
    let v: Value = serde_json::from_str(&text).unwrap_or_else(|e| panic!("{e}: {text}"));
    // mu3 refuses a plugin below a group/world-writable or foreign-owned
    // directory: a property of where this checkout lives, not of the plugin.
    let is_unsafe = v["error"]["code"] == "PLUGIN_UNSAFE";
    if is_unsafe && !strict {
        eprintln!("skipping: {}", v["error"]["message"]);
        return;
    }
    assert!(
        !is_unsafe,
        "build under a directory only you can write (CARGO_TARGET_DIR): {}",
        v["error"]["message"]
    );
    assert_eq!(v["ok"], true, "{text}");
    assert_eq!(out.status.code(), Some(0));
    let plugin = &v["data"]["plugin"];
    assert_eq!(plugin["name"], "mule");
    assert_eq!(plugin["protocol_version"], 1);
    for s in ["host", "link", "workspace"] {
        assert_eq!(
            plugin["seams"][s],
            json!({"harnesses": ["*"], "idempotent_effects": true}),
            "{s}"
        );
    }
    assert_eq!(plugin["seams"].as_object().unwrap().len(), 3);

    // The registration survives a listing (digest pinned, seams stored).
    let out = Command::new(&mu3)
        .args(["plugin", "list", "--db"])
        .arg(&db)
        .output()
        .unwrap();
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["ok"], true);
    assert_eq!(v["data"]["plugins"][0]["name"], "mule");
}
