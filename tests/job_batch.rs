mod common;

use std::fs;
use std::os::unix::fs::PermissionsExt;

use common::local::{ShimHost, stderr, tmux_available, write_exec};
use serde_json::{Value, json};

#[test]
fn a_failed_batch_poll_exits_without_per_job_answers() {
    let host = ShimHost::new("batch-failure");
    let mktemp = host.dir.join("mktemp");
    write_exec(
        &mktemp,
        "#!/bin/sh\n\
         [ -z \"$DROP_MASTER\" ] || : >\"$DROP_MASTER\"\n\
         echo 'cannot create batch directory' >&2\n\
         exit 1\n",
    )
    .unwrap();
    std::fs::set_permissions(mktemp, std::fs::Permissions::from_mode(0o755)).unwrap();

    let args = ["job-batch", "poll", "012345", "abcdef"];
    let failed = host.mule(&args);
    assert_eq!(failed.status.code(), Some(1), "{failed:?}");
    assert!(failed.stdout.is_empty());
    assert!(stderr(&failed).contains("cannot create batch directory"));

    let dropped = host
        .command(&args)
        .env("DROP_MASTER", host.dir.join("master-down"))
        .output()
        .unwrap();
    assert_eq!(dropped.status.code(), Some(3), "{dropped:?}");
    assert!(dropped.stdout.is_empty());
    assert!(stderr(&dropped).contains("no control master"));

    let offline = host.mule(&args);
    assert_eq!(offline.status.code(), Some(3), "{offline:?}");
    assert!(offline.stdout.is_empty());
    assert_eq!(host.ssh_calls().len(), 2);
}

#[test]
fn job_batch_preserves_mixed_states_and_binary_tails() {
    if !tmux_available() {
        eprintln!("skipping mixed job-batch states: tmux is not on PATH");
        return;
    }
    let host = ShimHost::new("batch-states");
    let jobs = host.jobs();
    for id in ["100001", "100002", "100003", "100004"] {
        let dir = jobs.join(id);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("cmd"), "true\n").unwrap();
    }
    let start = host
        .tmux
        .command(&[
            "-f",
            "/dev/null",
            "new-session",
            "-d",
            "-s",
            "mule-100001",
            "sleep 60",
        ])
        .output()
        .unwrap();
    assert!(start.status.success(), "{start:?}");
    fs::write(jobs.join("100002/rc"), "3\n").unwrap();
    fs::write(jobs.join("100002/drained"), "").unwrap();
    fs::write(jobs.join("100002/log"), [0, 255, 10]).unwrap();
    fs::write(jobs.join("100004/rc"), "corrupt\n").unwrap();

    let mut args = vec!["job-batch", "poll", "100005", "100002", "100003", "100004"];
    let missing: Vec<_> = (0..27).map(|i| format!("{i:06x}")).collect();
    args.extend(missing.iter().map(String::as_str));
    args.push("100001");
    let poll = host.mule(&args);
    assert!(poll.status.success(), "{poll:?}");
    let replies: Vec<Value> = serde_json::from_slice(&poll.stdout).unwrap();
    assert_eq!(replies.len(), 32);
    assert_eq!(replies[0]["state"], "missing");
    assert_eq!(replies[1]["state"], "done");
    assert_eq!(replies[1]["rc"], 3);
    assert_eq!(replies[1]["log_size"], 3);
    assert_eq!(replies[1]["drained"], true);
    assert_eq!(replies[2]["state"], "orphan");
    assert_eq!(replies[3]["state"], "unknown");
    assert!(replies[3]["reason"].as_str().unwrap().contains("corrupt"));
    assert!(
        replies[4..31]
            .iter()
            .all(|reply| reply["state"] == "missing")
    );
    assert_eq!(replies[31]["state"], "running");

    args.push("100006");
    assert_eq!(host.mule(&args).status.code(), Some(2));

    let tail = host.mule(&["job-batch", "tail", "100005", "100002"]);
    assert!(tail.status.success(), "{tail:?}");
    let replies: Vec<Value> = serde_json::from_slice(&tail.stdout).unwrap();
    assert_eq!(replies.len(), 2);
    assert!(replies[0]["error"].as_str().unwrap().contains("100005"));
    assert_eq!(replies[1], json!({"data": "AP8K", "cappedAt": null}));
}

#[test]
fn lookup_batch_keeps_exact_keys_and_duplicate_hits_in_order() {
    let host = ShimHost::new("batch-lookup");
    let jobs = host.jobs();
    for (id, key) in [
        ("100001", "01\n"),
        ("100002", "1\n"),
        ("100003", "dup\n"),
        ("100004", "dup\n"),
    ] {
        let dir = jobs.join(id);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("key"), key).unwrap();
    }

    let mut args = vec!["lookup", "--batch", "1", "dup", "missing", "1"];
    let missing: Vec<_> = (0..59).map(|i| format!("missing-{i}")).collect();
    args.extend(missing.iter().map(String::as_str));
    args.push("01");
    let lookup = host.mule(&args);
    assert!(lookup.status.success(), "{lookup:?}");
    let replies: Vec<Value> = serde_json::from_slice(&lookup.stdout).unwrap();
    assert_eq!(replies.len(), 64);
    assert_eq!(replies[0], "100002");
    assert!(
        replies[1]["error"]
            .as_str()
            .unwrap()
            .contains("names 2 jobs")
    );
    assert_eq!(replies[2], Value::Null);
    assert_eq!(replies[3], "100002");
    assert!(replies[4..63].iter().all(Value::is_null));
    assert_eq!(replies[63], "100001");

    args.push("one-too-many");
    assert_eq!(host.mule(&args).status.code(), Some(2));

    fs::write(jobs.join("100004/key"), "").unwrap();
    let failed = host.mule(&["lookup", "--batch", "01", "missing"]);
    assert_eq!(failed.status.code(), Some(1), "{failed:?}");
    assert!(failed.stdout.is_empty());
    assert!(stderr(&failed).contains("cannot read the job keys"));
}
