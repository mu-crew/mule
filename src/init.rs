//! Explicit local setup. mu owns its registry; use only its public CLI.

use std::io::{self, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path};
use std::process::{Command, Output, Stdio};

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::cli::shell_quote;
use crate::config::{self, Config};

const EXIT_REGISTRATION: i32 = 9;
const PLUGIN: &str = "mu-plugin-mule";
const MU3_PLUGIN: &str = "mu3-plugin-mule";

pub(crate) fn run(config_path: Option<&Path>, quiet: bool, replace: bool) -> Result<i32> {
    let path = match config_path {
        Some(path) => std::path::absolute(path)?,
        None => config::default_path()?,
    };
    let explicit = config_path.map(|_| path.as_path());
    let init = format!("mule init{}", config_arg(explicit));
    if config::seed(&path).with_context(|| {
        format!(
            "next: check that you can create {} and rerun `{init}`",
            path.display()
        )
    })? {
        writeln!(io::stdout(), "wrote {}", path.display())?;
    }
    let config = Config::load(&path)
        .with_context(|| format!("next: fix {} and rerun `{init}`", path.display()))?;
    for host in config.hosts() {
        writeln!(
            io::stdout(),
            "{}: {}",
            host.name,
            crate::errors::master_command(host)
        )?;
    }

    let mu = crate::helper::mu_on_path();
    let mu3 = crate::helper::mu3_on_path();
    if let Some(mu) = mu
        && let Err(e) = register(mu, explicit, replace)
    {
        let _ = writeln!(io::stderr(), "mule: {e:#}");
        return Ok(EXIT_REGISTRATION);
    }
    if let Some(mu3) = mu3
        && let Err(e) = register_mu3(mu3, explicit, replace)
    {
        let _ = writeln!(io::stderr(), "mule: {e:#}");
        return Ok(EXIT_REGISTRATION);
    }
    if mu.is_none() && mu3.is_none() {
        writeln!(
            io::stdout(),
            "neither mu nor mu3 on PATH; skipping plugin registration"
        )?;
    }

    if !quiet {
        let hint = if config.hosts().is_empty() {
            format!(
                "edit {} to configure a host, then rerun `{init}`",
                path.display()
            )
        } else if mu3.is_some() && mu.is_none() {
            "open the needed masters; add each mu3 host with `mu3 host add <name> --plugin mule --host-ref <name>`".into()
        } else if mu.is_some() {
            "open the needed masters; add each mu host with `mu host add <name> --plugin mule --fetch '<fetch command>'`".into()
        } else {
            "open the needed masters, then try `mule host list`".into()
        };
        let _ = writeln!(io::stderr(), "next: {hint}");
    }
    Ok(0)
}

#[derive(Deserialize)]
struct RegistryReply {
    ok: bool,
    data: Registry,
}

#[derive(Deserialize)]
struct Registry {
    items: Vec<Registration>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Registration {
    name: String,
    argv: Vec<String>,
    version: String,
    schema_digest: String,
}

fn register(mu: &Path, config: Option<&Path>, replace: bool) -> Result<()> {
    // The npm launcher runs the native mule from its platform package. Only
    // use the companion beside that binary, not some other install on PATH.
    let mule = std::env::current_exe()?.canonicalize()?;
    let plugin = mule.with_file_name(PLUGIN);
    let meta = std::fs::metadata(&plugin).with_context(|| {
        format!("missing companion {}\nnext: install a mule package that includes both binaries and rerun `mule init`", plugin.display())
    })?;
    check_trust(&mule, &plugin, &meta, config)?;

    let utf8 = |p: &Path| {
        p.to_str().map(str::to_owned).ok_or_else(|| {
            anyhow!("mu cannot register a non-UTF-8 path\nnext: move {} to a UTF-8 path and rerun `mule init`", p.display())
        })
    };
    let mut argv = vec![utf8(&plugin)?];
    if let Some(config) = config {
        argv.extend(["--config".into(), utf8(config)?]);
    }

    let registered = mu_output(mu, &["plugin", "list", "--json"])
        .and_then(|out| {
            let reply: RegistryReply =
                serde_json::from_slice(&out).context("reading mu's plugin list")?;
            ensure!(reply.ok, "mu plugin list did not report success");
            Ok(reply.data)
        })
        .context("next: check that `mu plugin list --json` works, then rerun `mule init`")?;
    let mut replacing = false;
    if let Some(row) = registered.items.into_iter().find(|row| row.name == "mule") {
        if row.argv != argv {
            // A Nix upgrade only changes the store hash in argv[0]; that is
            // safe to follow. Anything else may be a deliberate manual
            // registration that backs live hosts/jobs, so it needs --replace.
            ensure!(
                replace || is_nix_store_upgrade(&row.argv, &argv, PLUGIN),
                "mu already has a mule plugin with different arguments: {:?}\nnext: keep that registration, or run `mule init --replace` to switch it to this install (or `mu plugin rm mule` once unused) and rerun `mule init`",
                row.argv
            );
            replacing = true;
        } else {
            let (version, schema) = installed_metadata(&argv)
                .context("next: check the installed mule/plugin pair and rerun `mule init`")?;
            if row.version == version && row.schema_digest == schema {
                return Ok(());
            }
        }
    }
    let mut args = vec!["plugin", "add"];
    if replacing {
        args.push("--replace");
    }
    args.extend(["mule", "--"]);
    args.extend(argv.iter().map(String::as_str));
    if replacing {
        mu_output(mu, &args).context(
            "next: upgrade mu to a version whose `mu plugin add` supports --replace, or remove the plugin with `mu plugin rm mule` and rerun `mule init`",
        )?;
        writeln!(io::stdout(), "updated mule registration with mu")?;
    } else {
        mu_output(mu, &args)
            .context("next: fix the `mu plugin add` error and rerun `mule init`")?;
        writeln!(io::stdout(), "registered mule with mu")?;
    }
    Ok(())
}

#[derive(Deserialize)]
struct Mu3PluginListReply {
    ok: bool,
    data: Mu3PluginListData,
}

#[derive(Deserialize)]
struct Mu3PluginListData {
    plugins: Vec<Mu3PluginRow>,
}

#[derive(Deserialize)]
struct Mu3PluginRow {
    name: String,
    argv: Vec<String>,
}

fn register_mu3(mu3: &Path, config: Option<&Path>, replace: bool) -> Result<()> {
    let mule = std::env::current_exe()?.canonicalize()?;
    let plugin = mule.with_file_name(MU3_PLUGIN);
    let meta = std::fs::metadata(&plugin).with_context(|| {
        format!(
            "missing companion {}\nnext: install a mule package that includes {MU3_PLUGIN} and rerun `mule init`",
            plugin.display()
        )
    })?;
    check_trust(&mule, &plugin, &meta, config)?;

    let utf8 = |p: &Path| {
        p.to_str().map(str::to_owned).ok_or_else(|| {
            anyhow!(
                "mu3 cannot register a non-UTF-8 path\nnext: move {} to a UTF-8 path and rerun `mule init`",
                p.display()
            )
        })
    };
    let mut argv = vec![utf8(&plugin)?];
    if let Some(config) = config {
        argv.extend(["--config".into(), utf8(config)?]);
    }

    let registered = mu3_output(mu3, &["plugin", "list"])
        .and_then(|out| {
            let reply: Mu3PluginListReply =
                serde_json::from_slice(&out).context("reading mu3's plugin list")?;
            ensure!(reply.ok, "mu3 plugin list did not report success");
            Ok(reply.data.plugins)
        })
        .context("next: check that `mu3 plugin list` works, then rerun `mule init`")?;

    let mut updating = false;
    if let Some(row) = registered.into_iter().find(|row| row.name == "mule") {
        if row.argv != argv {
            ensure!(
                replace || is_nix_store_upgrade(&row.argv, &argv, MU3_PLUGIN),
                "mu3 already has a mule plugin with different arguments: {:?}\nnext: keep that registration, or run `mule init --replace` to switch it to this install (or `mu3 plugin rm mule` once unused) and rerun `mule init`",
                row.argv
            );
        }
        updating = true;
    }

    let mut args = vec!["plugin", "add", "mule"];
    if updating {
        args.push("--update");
    }
    args.push("--");
    args.extend(argv.iter().map(String::as_str));
    mu3_output(mu3, &args).context("next: fix the `mu3 plugin add` error and rerun `mule init`")?;
    if updating {
        writeln!(io::stdout(), "updated mule registration with mu3")?;
    } else {
        writeln!(io::stdout(), "registered mule with mu3")?;
    }
    Ok(())
}

fn mu3_output(mu3: &Path, args: &[&str]) -> Result<Vec<u8>> {
    let out = Command::new(mu3).args(args).stdin(Stdio::null()).output()?;
    checked_output(&format!("mu3 {} {}", args[0], args[1]), out)
}

/// True when `new` differs from `old` only by the Nix store path of the plugin.
fn is_nix_store_upgrade(old: &[String], new: &[String], bin_name: &str) -> bool {
    // Component-wise, so `/nix/store/../../home/...` (lexically matching,
    // resolving outside the store) is not mistaken for a Nix registration.
    let store = |s: &String| {
        let c: Vec<Component> = Path::new(s).components().collect();
        // `components()` silently drops interior `.`, so look at the raw text too.
        !s.split('/').any(|seg| seg == "." || seg == "..")
            && c.len() >= 5
            && c[0] == Component::RootDir
            && c[1] == Component::Normal("nix".as_ref())
            && c[2] == Component::Normal("store".as_ref())
            && c[3..].iter().all(|x| matches!(x, Component::Normal(_)))
            && c[c.len() - 1] == Component::Normal(bin_name.as_ref())
    };
    old.len() == new.len()
        && !old.is_empty()
        && old[1..] == new[1..]
        && store(&old[0])
        && store(&new[0])
}

fn mu_output(mu: &Path, args: &[&str]) -> Result<Vec<u8>> {
    let out = Command::new(mu).args(args).stdin(Stdio::null()).output()?;
    checked_output(&format!("mu {} {}", args[0], args[1]), out)
}

fn checked_output(command: &str, out: Output) -> Result<Vec<u8>> {
    ensure!(
        out.status.success(),
        "{command} failed ({}): {}",
        out.status,
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(out.stdout)
}

fn installed_metadata(argv: &[String]) -> Result<(String, String)> {
    // Compare what this installed binary actually declares with what mu last
    // checked. Comparing to mule's own version would miss version skew.
    let mut child = Command::new(&argv[0])
        .args(&argv[1..])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("starting mu-plugin-mule for its handshake")?;
    let write = writeln!(
        child.stdin.take().expect("piped stdin"),
        "{}",
        json!({"jsonrpc":"2.0", "id":1, "method":"initialize",
               "params":{"protocol":{"min":1,"max":1},"mu":"mule init"}})
    ); // EOF after the one request also shuts down the child.
    let out = checked_output(PLUGIN, child.wait_with_output()?)?;
    write?;
    let msg: Value = serde_json::from_slice(&out).context("reading mu-plugin-mule handshake")?;
    let result = &msg["result"];
    ensure!(
        msg["jsonrpc"] == "2.0" && msg["id"] == 1 && result["plugin"]["name"] == "mule",
        "unexpected mu-plugin-mule handshake reply"
    );
    let version = result["plugin"]["version"].as_str();
    let schema = result["schema"].as_str();
    match (version, schema) {
        (Some(version), Some(schema)) => Ok((version.into(), schema.into())),
        _ => bail!("mu-plugin-mule handshake lacks version or schema"),
    }
}

fn check_trust(
    mule: &Path,
    plugin: &Path,
    meta: &std::fs::Metadata,
    config: Option<&Path>,
) -> Result<()> {
    let path = plugin.display();
    ensure!(
        meta.is_file(),
        "{path} is not a regular file\nnext: reinstall mule with its companion binary"
    );
    ensure!(
        meta.mode() & 0o022 == 0,
        "{path} is group- or world-writable\nnext: reinstall mule into a user-owned directory with both binaries mode 0755"
    );
    // Match mu's trust check: accept binaries owned by the current user or
    // root (e.g. Nix store / system installs), as long as they are not
    // group/world-writable and are executable by this user.
    let my_uid = unsafe { libc::getuid() };
    if meta.uid() == my_uid || meta.uid() == 0 {
        let exec_bit = if meta.uid() == 0 && my_uid != 0 {
            0o001
        } else {
            0o100
        };
        ensure!(
            meta.mode() & exec_bit != 0,
            "{path} is not executable by you\nnext: run `chmod u+x {}` and rerun `mule init`",
            shell_quote(&plugin.to_string_lossy())
        );
        return Ok(());
    }
    let config_arg = config_arg(config);
    // Copy mule and every companion beside it. init registers mu first, so a
    // recovery that copied only mu-plugin-mule left mu3-plugin-mule behind and
    // the private init then exited 9.
    let dir = mule.parent().unwrap_or(Path::new("."));
    let mut bins = vec![shell_quote(&mule.to_string_lossy())];
    for name in [PLUGIN, MU3_PLUGIN] {
        let companion = dir.join(name);
        if companion.is_file() {
            bins.push(shell_quote(&companion.to_string_lossy()));
        }
    }
    bail!(
        "{path} is not owned by you; mu won't register it\nnext: as your normal user, install a private copy of mule and its plugin binaries:\n  \
         mkdir -p -m 0700 \"$HOME/.local/libexec/mule\"\n  \
         install -m 0755 {} \"$HOME/.local/libexec/mule/\"\n  \
         \"$HOME/.local/libexec/mule/mule\" init{config_arg}",
        bins.join(" ")
    );
}

fn config_arg(config: Option<&Path>) -> String {
    config.map_or_else(String::new, |path| {
        format!(" --config {}", shell_quote(&path.to_string_lossy()))
    })
}

#[cfg(test)]
mod tests {
    use super::is_nix_store_upgrade;

    fn v(a: &[&str]) -> Vec<String> {
        a.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn nix_store_upgrade_rules() {
        use super::{MU3_PLUGIN, PLUGIN};
        let old = "/nix/store/aaa-mule/bin/mu-plugin-mule";
        let new = "/nix/store/bbb-mule/bin/mu-plugin-mule";
        assert!(is_nix_store_upgrade(&v(&[old]), &v(&[new]), PLUGIN));
        assert!(is_nix_store_upgrade(
            &v(&["/nix/store/aaa-mule/bin/mu3-plugin-mule"]),
            &v(&["/nix/store/bbb-mule/bin/mu3-plugin-mule"]),
            MU3_PLUGIN
        ));
        assert!(!is_nix_store_upgrade(&v(&[old]), &v(&[new]), MU3_PLUGIN));
        let cfg = ["--config", "/c.toml"];
        assert!(is_nix_store_upgrade(
            &v(&[old, cfg[0], cfg[1]]),
            &v(&[new, cfg[0], cfg[1]]),
            PLUGIN
        ));
        assert!(!is_nix_store_upgrade(
            &v(&[old, cfg[0], cfg[1]]),
            &v(&[new, cfg[0], "/d.toml"]),
            PLUGIN
        ));
        assert!(!is_nix_store_upgrade(&v(&[old]), &v(&[new, "x"]), PLUGIN));
        assert!(!is_nix_store_upgrade(
            &v(&["/home/u/.npm/mu-plugin-mule"]),
            &v(&[new]),
            PLUGIN
        ));
        assert!(!is_nix_store_upgrade(
            &v(&[old]),
            &v(&["/usr/bin/mu-plugin-mule"]),
            PLUGIN
        ));
        assert!(!is_nix_store_upgrade(
            &v(&[old]),
            &v(&["/nix/store/x/other"]),
            PLUGIN
        ));
        assert!(!is_nix_store_upgrade(&[], &[], PLUGIN));
        for bad in [
            "/nix/store/../../home/u/.local/bin/mu-plugin-mule",
            "/nix/store/./foo/bin/mu-plugin-mule",
        ] {
            assert!(!is_nix_store_upgrade(&v(&[bad]), &v(&[new]), PLUGIN));
            assert!(!is_nix_store_upgrade(&v(&[old]), &v(&[bad]), PLUGIN));
        }
    }
}
