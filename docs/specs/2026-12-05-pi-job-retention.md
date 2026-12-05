# Bound Pi remote job retention

Pi leaves one keyed Mule job per detached tool call. On linuxpc, 501 finished Pi jobs used little disk but enlarged the key scan on every dispatch. Keep recovery for interrupted calls without retaining routine tool output indefinitely.

- Pi opts in with `mule run --key K --expire-key`. Ordinary keys, including lease keys, keep their existing lifetime. Do not change existing jobs retroactively.
- On a later dispatch, prune opted-in jobs whose exit record is older than seven days, only when both tmux sessions are proven absent and the state is readable. Age from completion, not dispatch. Keep running, orphaned and uncertain keyed jobs.
- A pruned key can be reused. Pi startup only looks up interrupted calls; it reports an unavailable result without automatically starting the command. A lookup miss cannot distinguish expiry from a call that never started.
- Verify with the real CLI and remote scripts on a private tmux fixture, plus Pi's detached tool and reattach tests. No key index, acknowledgement protocol or live-host cleanup in this change.
