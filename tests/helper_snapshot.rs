//! Every ssh mule spawns is the one it resolved first. Its own file: it sets
//! `PATH` for the whole process, before anything reads it.

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::Duration;

use mule::config::Config;
use mule::transport::{Control, Feed, Ssh, Transport};

fn ssh(dir: &Path, name: &str) {
    let path = dir.join("ssh");
    std::fs::write(&path, format!("#!/bin/sh\ncat >/dev/null\necho {name}\n")).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

#[test]
fn a_session_with_stdin_runs_the_ssh_the_other_calls_do() {
    let root = std::env::temp_dir().join(format!("mule-snapshot-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let (early, late) = (root.join("early"), root.join("late"));
    std::fs::create_dir_all(&early).unwrap();
    std::fs::create_dir_all(&late).unwrap();
    ssh(&late, "late");
    let rest = std::env::var("PATH").unwrap_or_default();
    // SAFETY: the only test in this process, before any thread starts.
    unsafe {
        std::env::set_var("XDG_STATE_HOME", &root);
        std::env::set_var(
            "PATH",
            format!("{}:{}:{rest}", early.display(), late.display()),
        );
    }
    let host = Config::parse("[hosts.dev]\ntarget = \"dev\"\nsocket = \"/tmp/mule.sock\"\n")
        .unwrap()
        .host(None)
        .unwrap()
        .clone();

    assert_eq!(Ssh.run(&host, "true").unwrap().stdout, b"late\n");
    ssh(&early, "early");

    let control = Control::default();
    let feed = Feed {
        payload: b"",
        control: &control,
        kill_after: Duration::from_secs(20),
        max_stdout: 1024,
    };
    // Ends the shim's `cat`.
    let closer = {
        let control = control.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(500));
            control.lock().unwrap().abandon();
        })
    };
    let out = Ssh.run_with_stdin(&host, "true", &feed).unwrap();
    closer.join().unwrap();

    assert_eq!(String::from_utf8_lossy(&out.stdout), "late\n");
    let _ = std::fs::remove_dir_all(&root);
}
