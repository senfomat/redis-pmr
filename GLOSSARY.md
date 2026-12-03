# Glossary

**Mutation**: The state of one key to apply on a target: a DUMP payload plus absolute expiry, or a deletion.

**Mutation transfer**: Reading Mutations from the local server and writing them to a target. Owned by `mutation_io`, because both halves share the echo protocol.

**Verdict**: The judgement about one server (`OK`, `SELF`, `FIXABLE`, `REJECTED`) with a message. Produced by `judge_local` / `judge_target` in `preflight`, consumed by the listener, the targets and `--check`.

**Reconcile**: Re-marking every key matching the patterns as dirty (via SCAN) for all or some targets, to recover events that were lost. Requested from the listener (reconnect), from targets (after a buffer overflow) and served by the `Reconciler`.

**Echo**: A deletion on a node that was itself written by another redis-pmr. Replicating it back would ping-pong and could delete a newer value.

**Echo marker**: A short-lived key (`echo_marker_prefix` + key) set before a replicated `DEL` on a target. The target's snapshot of that key consumes it and classifies the deletion as an Echo instead of replicating it.
