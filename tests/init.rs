mod common;

use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use common::local::{SPAWN_GATE, copy_exec, scratch, write_exec};

struct Install(PathBuf);

impl Install {
    fn new() -> Self {
        let root = scratch("init").canonicalize().unwrap();
        fs::create_dir(root.join("bin")).unwrap();
        // A copy, not a link: `init` resolves its own path and looks for the
        // companions beside it, so a link would find Cargo's.
        copy_exec(env!("CARGO_BIN_EXE_mule"), root.join("bin/mule")).unwrap();
        Self(root)
    }

    fn script(&self, name: &str, body: &str) {
        let path = self.0.join("bin").join(name);
        write_exec(&path, format!("#!/bin/sh\nset -eu\n{body}\n")).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    fn config(&self) -> PathBuf {
        self.0.join(".config/mule/config.toml")
    }

    fn meta(&self, version: &str, schema: &str) {
        fs::write(self.0.join("version"), version).unwrap();
        fs::write(self.0.join("schema"), schema).unwrap();
    }

    fn fake_mu(&self) {
        self.script(
            "mu",
            r#"
case "$*" in
    'plugin list --json')
        if [ -f "$HOME/registry" ]; then
            while IFS= read -r line; do printf '%s\n' "$line"; done < "$HOME/registry"
        else printf '{"ok":true,"data":{"items":[],"count":0},"next":null}\n'; fi ;;
    'plugin add mule -- '*)
        [ "$#" = 5 ]
        [ "$5" = "$HOME/bin/mu-plugin-mule" ]
        IFS= read -r version < "$HOME/version" || true
        IFS= read -r schema < "$HOME/schema" || true
        printf '{"ok":true,"data":{"items":[{"name":"mule","argv":["%s"],"version":"%s","schemaDigest":"%s"}],"count":1},"next":null}\n' \
            "$5" "$version" "$schema" > "$HOME/registry"
        echo add >> "$HOME/adds" ;;
    *) echo "unexpected mu call: $*" >&2; exit 42 ;;
esac
"#,
        );
    }

    fn init(&self, args: &[&str]) -> Output {
        // A parallel test may be writing an executable; don't inherit its fd.
        let _gate = SPAWN_GATE.read().unwrap();
        Command::new(self.0.join("bin/mule"))
            .arg("init")
            .args(args)
            .env_clear()
            .env("HOME", &self.0)
            .env("PATH", self.0.join("bin"))
            .output()
            .unwrap()
    }
}

impl Drop for Install {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn success(out: Output) -> String {
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{}: {stderr}", out.status);
    assert!(stderr.contains("next:"), "{stderr}");
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn no_mu_seeds_once_without_needing_the_plugin() {
    let h = Install::new();
    let out = success(h.init(&[]));
    assert_eq!(
        out.lines()
            .filter(|l| l.contains("neither mu nor mu3 on PATH"))
            .count(),
        1
    );
    let seeded = fs::read_to_string(h.config()).unwrap();
    assert_eq!(seeded, mule::config::TEMPLATE);
    let master = seeded
        .lines()
        .find(|line| line.starts_with("#   ssh -MNf "))
        .expect("the template has a master setup example");
    assert!(
        master.contains("-o StreamLocalBindUnlink=yes"),
        "template master must replace stale forward sockets: {master}"
    );
    let edited = "# keep this\n";
    fs::write(h.config(), edited).unwrap();
    success(h.init(&[]));
    assert_eq!(fs::read_to_string(h.config()).unwrap(), edited);
}

#[test]
fn prints_each_master_command_without_running_ssh() {
    let h = Install::new();
    h.script("ssh", "echo ssh >> \"$HOME/ssh-called\"; exit 42");
    let path = h.0.join("custom.toml");
    let config = "[hosts.dev]\ntarget = 'build'\n[hosts.box]\n";
    fs::write(&path, config).unwrap();
    let out = success(h.init(&["--config", path.to_str().unwrap()]));
    assert_eq!(out.matches("ssh -MNf").count(), 2, "{out}");
    assert!(
        out.contains("dev.sock") && out.contains("box.sock"),
        "{out}"
    );
    assert!(!h.0.join("ssh-called").exists());
    assert!(!h.config().exists());
    assert_eq!(fs::read_to_string(path).unwrap(), config);
}

#[test]
fn adds_on_first_run_and_refreshes_only_when_version_or_schema_changes() {
    let h = Install::new();
    h.fake_mu();
    h.script(
        "mu-plugin-mule",
        r#"
IFS= read -r request
case "$request" in *initialize*) ;; *) exit 42 ;; esac
IFS= read -r version < "$HOME/version" || true
IFS= read -r schema < "$HOME/schema" || true
printf '{"jsonrpc":"2.0","id":1,"result":{"plugin":{"name":"mule","version":"%s"},"schema":"%s"}}\n' "$version" "$schema"
"#,
    );
    let adds = h.0.join("adds");
    for (version, schema, expected_adds) in [
        ("1.0.0", "sha256:one", 1),
        ("1.0.0", "sha256:one", 1),
        ("1.1.0", "sha256:one", 2),
        ("1.1.0", "sha256:two", 3),
        ("1.1.0", "sha256:two", 3),
    ] {
        h.meta(version, schema);
        success(h.init(&[]));
        assert_eq!(
            fs::read_to_string(&adds).unwrap().lines().count(),
            expected_adds
        );
    }
    let row: serde_json::Value =
        serde_json::from_slice(&fs::read(h.0.join("registry")).unwrap()).unwrap();
    let row = &row["data"]["items"][0];
    assert_eq!(row["name"], "mule");
    assert_eq!(row["version"], "1.1.0");
    assert_eq!(row["schemaDigest"], "sha256:two");
}

#[test]
fn accepts_a_root_owned_non_writable_target() {
    let root_owned = Path::new("/bin/sh");
    if fs::metadata(root_owned).unwrap().uid() != 0 {
        return;
    }
    let h = Install::new();
    h.fake_mu();
    fs::write(h.0.join("version"), "1.0.0").unwrap();
    fs::write(h.0.join("schema"), "sha256:one").unwrap();
    symlink(root_owned, h.0.join("bin/mu-plugin-mule")).unwrap();
    let out = h.init(&[]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !stderr.contains("not owned by you"),
        "root-owned target should pass trust check: {stderr}"
    );
    assert!(
        h.0.join("adds").exists(),
        "root-owned target should reach mu plugin add: {stderr}"
    );
}

#[test]
fn refuses_group_writable_plugin() {
    let h = Install::new();
    h.fake_mu();
    h.script("mu-plugin-mule", "exit 42");
    fs::set_permissions(
        h.0.join("bin/mu-plugin-mule"),
        fs::Permissions::from_mode(0o775),
    )
    .unwrap();
    let out = h.init(&[]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(9), "{stderr}");
    assert!(stderr.contains("group- or world-writable"), "{stderr}");
    assert!(!h.0.join("adds").exists());
}

impl Install {
    /// A mu that logs every call and has mule registered from `old` argv[0].
    fn mu_with_registration(&self, old: &str, accept_replace: bool) {
        fs::write(
            self.0.join("registry"),
            format!(
                r#"{{"ok":true,"data":{{"items":[{{"name":"mule","argv":["{old}"],"version":"1","schemaDigest":"s"}}],"count":1}},"next":null}}"#
            ) + "\n",
        )
        .unwrap();
        let replace = if accept_replace {
            "echo replace >> \"$HOME/replaces\""
        } else {
            "echo 'error: unknown option --replace' >&2; exit 2"
        };
        self.script(
            "mu",
            &format!(
                r#"
case "$*" in
    'plugin list --json') while IFS= read -r line; do printf '%s\n' "$line"; done < "$HOME/registry" ;;
    'plugin add --replace mule -- '*) {replace} ;;
    *) echo "unexpected mu call: $*" >&2; exit 42 ;;
esac
"#
            ),
        );
        self.script(
            "mu-plugin-mule",
            r#"printf '{"jsonrpc":"2.0","id":1,"result":{"plugin":{"name":"mule","version":"1"},"schema":"s"}}\n'"#,
        );
    }
}

#[test]
fn refuses_a_differing_registration_and_hints_at_replace() {
    let h = Install::new();
    h.mu_with_registration("/home/u/.npm/bin/mu-plugin-mule", true);
    let out = h.init(&[]);
    assert_eq!(out.status.code(), Some(9));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("mule init --replace"), "{stderr}");
    assert!(!h.0.join("replaces").exists());
}

#[test]
fn explicit_replace_updates_any_differing_registration() {
    let h = Install::new();
    h.mu_with_registration("/home/u/.npm/bin/mu-plugin-mule", true);
    let out = success(h.init(&["--replace"]));
    assert!(out.contains("updated mule registration with mu"), "{out}");
    assert!(h.0.join("replaces").exists());
}

#[test]
fn refuses_differing_config_even_for_nix_paths() {
    let h = Install::new();
    h.mu_with_registration("/nix/store/aaa-mule/bin/mu-plugin-mule", true);
    let out = h.init(&["--config", h.0.join("c.toml").to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(9));
    assert!(!h.0.join("replaces").exists());
}

#[test]
fn old_mu_without_replace_exits_9_with_upgrade_hint() {
    let h = Install::new();
    h.mu_with_registration("/home/u/.npm/bin/mu-plugin-mule", false);
    let out = h.init(&["--replace"]);
    assert_eq!(out.status.code(), Some(9));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("upgrade mu"), "{stderr}");
}

impl Install {
    fn fake_mu3(&self) {
        self.script(
            "mu3",
            r#"
case "$*" in
    'plugin list')
        printf '{"ok":true,"data":{"plugins":[]}}\n' ;;
    'plugin add mule -- '*|'plugin add mule --update -- '*)
        echo add >> "$HOME/mu3-adds" ;;
    *) echo "unexpected mu3 call: $*" >&2; exit 42 ;;
esac
"#,
        );
    }
}

#[test]
fn mu3_only_init_hints_host_add_not_acquire() {
    let h = Install::new();
    h.fake_mu3();
    h.script("mu3-plugin-mule", "exit 0");
    fs::create_dir_all(h.config().parent().unwrap()).unwrap();
    fs::write(h.config(), "[hosts.box]\ntarget = \"box\"\n").unwrap();
    let out = h.init(&[]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{}: {stderr}", out.status);
    assert!(
        stderr.contains("mu3 host add <name> --plugin mule --host-ref <name>"),
        "{stderr}"
    );
    assert!(!stderr.contains("host acquire"), "{stderr}");
}

fn foreign_owned_executable() -> Option<PathBuf> {
    let probe = scratch("uid").join("probe");
    fs::create_dir_all(probe.parent()?).ok()?;
    fs::write(&probe, b"x").ok()?;
    let my_uid = fs::metadata(&probe).ok()?.uid();
    let _ = fs::remove_file(&probe);
    for dir in ["/usr/bin", "/bin", "/usr/sbin"] {
        let Ok(entries) = fs::read_dir(dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(meta) = fs::metadata(&path) else {
                continue;
            };
            if meta.is_file()
                && meta.uid() != 0
                && meta.uid() != my_uid
                && meta.mode() & 0o111 != 0
                && meta.mode() & 0o022 == 0
            {
                return Some(path);
            }
        }
    }
    None
}

#[test]
fn foreign_owned_plugin_recovery_copies_both_companions() {
    let Some(foreign) = foreign_owned_executable() else {
        eprintln!("skipping: no foreign-owned executable to stand in for an untrusted plugin");
        return;
    };
    let h = Install::new();
    h.fake_mu();
    h.fake_mu3();
    copy_exec(
        env!("CARGO_BIN_EXE_mu-plugin-mule"),
        h.0.join("bin/mu-plugin-mule"),
    )
    .unwrap();
    copy_exec(
        env!("CARGO_BIN_EXE_mu3-plugin-mule"),
        h.0.join("bin/mu3-plugin-mule"),
    )
    .unwrap();
    fs::remove_file(h.0.join("bin/mu-plugin-mule")).unwrap();
    symlink(&foreign, h.0.join("bin/mu-plugin-mule")).unwrap();
    let out = h.init(&[]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(9), "{stderr}");
    assert!(stderr.contains("not owned by you"), "{stderr}");
    let install = stderr
        .lines()
        .find(|line| line.contains("install -m 0755"))
        .unwrap_or("");
    assert!(
        install.contains("mu-plugin-mule") && install.contains("mu3-plugin-mule"),
        "recovery must copy both companions, got: {stderr}"
    );
}
