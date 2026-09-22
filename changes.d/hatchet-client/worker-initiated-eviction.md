 -  Worker-initiated eviction. A durable task can declare when a run of it that
    is merely *waiting* may be handed back to the engine, so the worker's
    `durable` slot it is holding can run something else:
    `TaskBuilder::eviction_policy(EvictionPolicy::ttl(..))`, with
    `.allow_capacity_eviction(bool)` and `.priority(i32)`. The defaults are the
    official Go SDK's — fifteen minutes, capacity eviction allowed, priority
    zero (lower goes first).

    The worker looks at its waiting runs once a second and hands back at most
    one at a time: it sends `evict_invocation`, waits for the engine's
    `eviction_ack`, and only then cancels the run locally. Cancelling it is
    what frees the slot, and it is the same cancellation an engine-sent
    eviction takes — the handler wakes out of its wait and **no terminal event
    is reported**, because a run handed back belongs to the engine. The engine
    assigns the task again when what it was waiting for happens (measured at
    0.7 to 1.5 seconds after the event, on both supported engines), with
    `invocation_count` one higher, and the handler replays its durable log
    from the top. Eviction is therefore safe exactly when a replay is.

     -  Which run goes is the Go SDK's rule, behaviour for behaviour: a wait
        past its TTL first; failing that, and only when as many runs are
        waiting as the worker has durable slots, one that has been waiting at
        least ten seconds and allows capacity eviction; and among equals the
        lowest priority, then the longest wait.
     -  The TTL is measured from **entering a wait**, not from the start of the
        run: a busy run is never evicted, and a handler that waits, works and
        waits again starts the clock over. Nested waits count once, dated from
        the outermost.
     -  A durable task with no policy is never handed back, but it does count
        towards capacity pressure — it occupies a slot just the same.
     -  Nothing about a policy reaches the engine: a task carrying one
        registers byte for byte as it would without.
     -  A policy on an ordinary (non-durable) handler, or one whose TTL is
        zero, is an `Error::InvalidDeclaration` at registration rather than a
        policy that quietly never fires.
     -  There is deliberately **no** eviction at shutdown, unlike the Go SDK's
        `EvictAllWaiting`: this SDK's graceful shutdown waits for the runs in
        flight, and throwing the waiting ones off the worker would take back
        the very time the drain is there to give them. The manager stops with
        the durable stream, after the drain.
     -  Eviction needs no version gate in practice: it works on every engine
        this SDK supports, v0.80.0 included. The check exists so that a lower
        floor one day would drop the policies with a warning rather than act on
        them.
