# Use Single-Key Lua Scripts with Compensating Cleanup for Redis Join Window

To keep the shared Redis **Join Window** compatible with Redis Cluster without triggering `CROSSSLOT` errors, we split atomic pairing and timeout claiming into three single-key Lua scripts (`UPSERT_AND_PAIR_LUA` on `diff:pending:{request_id}`, `CLAIM_EXPIRED_LUA` on `diff:deadlines`, and `POP_PENDING_LUA` on `diff:pending:{request_id}`) rather than executing one multi-key Lua script across pending hashes, deadline sorted sets, and traffic-type index sets. After `UPSERT_AND_PAIR_LUA` records a waiting entry and updates `diff:deadlines` / `diff:pending_type:*`, the writer immediately verifies with `HEXISTS` and removes stale deadline/index entries if the opposite role paired and deleted the hash in between.

## Considered Options

- **Single multi-key Lua script**: Simpler mental model on standalone Redis, but fails with `CROSSSLOT` on Redis Cluster unless all keys share one hash tag (which would collapse all traffic onto a single shard).
- **Single-key Lua scripts + compensating cleanup (chosen)**: Preserves strictly once-only pairing and timeout claiming across replicas while allowing `diff:pending:{request_id}` to shard evenly across Redis Cluster slots.

## Consequences

- `diff:pending_type:{read|write}` and `diff:deadlines` are eventually consistent for brief microseconds between Lua execution and index cleanup, so `claim_expired` tolerates already-paired IDs whose pending hash was deleted (`POP_PENDING_LUA` returns `nil`) without emitting duplicate `SHADOW_MISSING_OR_TIMEOUT` verdicts.
