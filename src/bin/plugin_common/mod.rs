use std::io::Read;
use std::path::PathBuf;
use std::thread;

/// A `cargo install` or a build puts both binaries in one directory.
pub(super) fn bundled_mule() -> Option<PathBuf> {
    std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(|d| d.join("mule")))
        .filter(|p| p.is_file())
}

/// Keep a prefix of the stream and drain the rest to avoid blocking the child.
pub(super) fn drain<const N: usize>(
    mut r: impl Read + Send + 'static,
    cap: usize,
) -> thread::JoinHandle<(Vec<u8>, bool)> {
    thread::spawn(move || {
        let (mut kept, mut cut) = (Vec::new(), false);
        let mut buf = [0u8; N];
        while let Ok(n) = r.read(&mut buf) {
            if n == 0 {
                break;
            }
            let room = cap - kept.len();
            cut |= n > room;
            kept.extend_from_slice(&buf[..n.min(room)]);
        }
        (kept, cut)
    })
}

pub(super) fn signal(pid: i32, sig: i32) {
    // SAFETY: kill(2) takes only scalar arguments.
    unsafe { libc::kill(pid, sig) };
}

/// Keep a prefix of `s` whose JSON encoding is at most `max` bytes (quotes
/// excluded), cut on a char boundary. Returns whether anything was dropped.
pub(super) fn clip_encoded(s: String, max: usize) -> (String, bool) {
    let mut used = 0;
    for (i, c) in s.char_indices() {
        let w = match c {
            '"' | '\\' | '\n' | '\r' | '\t' | '\u{8}' | '\u{c}' => 2,
            c if (c as u32) < 0x20 => 6,
            c => c.len_utf8(),
        };
        if used + w > max {
            return (s[..i].to_string(), true);
        }
        used += w;
    }
    (s, false)
}
