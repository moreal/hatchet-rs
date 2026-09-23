# Running the examples against hatchet-lite

Twelve of these are `hatchet-client` examples and one, `rest_admin`, is
`hatchet-rest`'s. They need a real Hatchet engine to talk to; this walkthrough
brings up `hatchet-lite` v0.107.0 in Docker, points the examples at it, runs
each one, and cleans up afterwards.

Everything here was verified by hand: start the containers below, follow the
steps literally, and you should see the same final line each example prints.

## 1. Start Postgres and hatchet-lite

`hatchet-lite` needs a Postgres database and its own container, on a
user-defined Docker network so the two can resolve each other by name (the
default bridge network has no DNS).

```sh
docker network create hatchet-rs-examples-net

docker run -d --name hatchet-rs-examples-pg \
  --network hatchet-rs-examples-net \
  -e POSTGRES_USER=hatchet \
  -e POSTGRES_PASSWORD=hatchet \
  -e POSTGRES_DB=hatchet \
  postgres:15

docker run -d --name hatchet-rs-examples-engine \
  --network hatchet-rs-examples-net \
  -p 7077:7077 \
  -p 8888:8888 \
  -e DATABASE_URL="postgresql://hatchet:hatchet@hatchet-rs-examples-pg:5432/hatchet?sslmode=disable" \
  -e SERVER_AUTH_COOKIE_DOMAIN=localhost \
  -e SERVER_AUTH_COOKIE_INSECURE=t \
  -e SERVER_AUTH_SET_EMAIL_VERIFIED=t \
  -e SERVER_GRPC_BIND_ADDRESS=0.0.0.0 \
  -e SERVER_GRPC_BROADCAST_ADDRESS=localhost:7077 \
  -e SERVER_GRPC_INSECURE=t \
  -e SERVER_GRPC_PORT=7077 \
  -e SERVER_INTERNAL_CLIENT_INTERNAL_GRPC_BROADCAST_ADDRESS=localhost:7077 \
  -e SERVER_SECURITY_CHECK_ENABLED=false \
  -e SERVER_URL=http://localhost:8888 \
  ghcr.io/hatchet-dev/hatchet/hatchet-lite:v0.107.0
```

`-p 7077:7077` publishes the engine's gRPC port on the host under the same
number the token below expects (`localhost:7077`); if you map it to a
different host port, set `HATCHET_CLIENT_HOST_PORT` accordingly in step 3
instead of relying on the token's own address. `-p 8888:8888` publishes the
REST API and dashboard; `rest_admin` needs it.

## 2. Wait for it to be ready, and get a token

Postgres reports healthy fast; `hatchet-lite` takes a little longer to
migrate the database and seed its default tenant. The token command is the
first thing that succeeds once that is done — poll it rather than the logs:

```sh
until docker exec hatchet-rs-examples-engine \
    /hatchet-admin token create --config /config \
    --tenant-id 707d0855-80ab-4e1f-a156-f1c4546cbf52 \
    2>/dev/null | tail -1 | grep -qE '^ey'; do
  sleep 2
done

TOKEN=$(docker exec hatchet-rs-examples-engine \
  /hatchet-admin token create --config /config \
  --tenant-id 707d0855-80ab-4e1f-a156-f1c4546cbf52 | tail -1)
```

`707d0855-80ab-4e1f-a156-f1c4546cbf52` is the tenant `hatchet-lite` seeds on
first boot; there is only ever this one tenant on a fresh instance.

## 3. Point the examples at it

```sh
export HATCHET_CLIENT_TOKEN="$TOKEN"
export HATCHET_CLIENT_HOST_PORT="localhost:7077"
export HATCHET_CLIENT_TLS_STRATEGY="none"
```

`hatchet-lite` speaks plaintext gRPC, hence `TLS_STRATEGY=none`. The token
already carries the right namespace and tenant; `HATCHET_CLIENT_HOST_PORT`
overrides the `localhost:7077` the token's own claims point at, which matters
when the host has mapped the container's port 7077 to something else.

## 4. Run each example

Every example is self-contained: it registers a worker, triggers (or waits
for) work, prints one clear final line, and exits on its own — except
`long_running` in its default mode, which waits for `Ctrl-C`. Run them one at
a time; each opens its own connection and its own worker.

```sh
cargo run -p hatchet-client --example standalone_task
```
Expected final line: `worker returned: Hello, Hatchet!`

```sh
cargo run -p hatchet-client --example dag_workflow
```
Expected final line: `fetch produced a total of 21; summarize said: order ord-42 has 3 item(s) worth 21`
(the workflow also declares a `cleanup` task with `Workflow::on_failure`; this
run succeeds, so it never runs and prints nothing)

```sh
cargo run -p hatchet-client --example event_trigger
```
Expected final line: `the event-triggered task acknowledged order ord-1001`
(the event id printed on the line before it is different every run)

```sh
cargo run -p hatchet-client --example conditions
```
Expected final line: `published chg-7 after the approval event; open-ticket was skipped: true`
(the event id printed on the line before it is different every run. `publish`
waits for an approval event *or* a ten-second sleep, whichever comes first,
and the example pushes the event, so the run ends in well under ten seconds
and says which of the two released the task; `open-ticket` is skipped because
the review came back clean)

```sh
cargo run -p hatchet-client --example worker_labels
```
Expected final line: `ran on worker <id> (the linux-labelled worker is <the same id>); matched: true`

```sh
cargo run -p hatchet-client --example rate_limits
```
Expected final line: `both rate-limited runs completed: 1, 2`
(the example puts a 1-per-second static rate limit before registering the
task that spends it, then triggers two runs at once; the engine queues the
second one behind the first instead of failing it)

```sh
LONG_RUNNING_ONE_SHOT=1 cargo run -p hatchet-client --example long_running
```
Expected final line (the run id printed on it is different every run):
`one-shot run <run id> ended as Error::RunCancelled: cancelled from the client side, not a failure`
(the example triggers a ten-iteration run with `run_no_wait`, lets it report
two iterations of progress, then cancels it from the client side with
`handle.cancel()`)

Without `LONG_RUNNING_ONE_SHOT`, `long_running` instead registers its worker
and sits there — trigger a run of its `crunch` task by hand (from another
terminal, or the Hatchet dashboard at the engine's `SERVER_URL`) and watch its
logs and progress stream appear there; cancelling that run — from another
process via `client.runs().cancel([run_id])`/`handle.cancel()`, or from the
dashboard — is what exercises `Context::cancelled()`. `Ctrl-C` (or a second
`Ctrl-C`, if you are not willing to wait out a run still in flight) stops the
worker either way.

```sh
cargo run -p hatchet-client --example output_stream
```
Expected final line (the run id is different every run):
`read 5 chunk(s) of run <run id> while it worked; it summarised 5 word(s)`
(the example subscribes by a metadata tag *before* triggering, which is the
only way to be sure of catching the first chunk, then prints each chunk's
index and payload as it arrives)

```sh
cargo run -p hatchet-client --example durable_approval
```
Expected final line: `order ord-durable-1 settled on quote Q-ord-durable-1; approved: true`
(the task memoises its quote, then waits — as a *condition* of the wait, not
a `select!` race, so a worker restart mid-wait replays the same request
rather than a different one — for an `approved` event or an hour-long
fallback sleep; the example pushes the event once the handler has reached
the wait, verified against `hatchet-lite` v0.107.0)

```sh
cargo run -p hatchet-client --example durable_fanout
```
Expected final line: `fanout of squares(1, 2, 3) summed to 14`
(a durable handler spawns three children with one `spawn_many` call, prints
each child's run id as soon as it is spawned — before any of them has
finished — then awaits their results one at a time and sums them; a replay
of the same spawn is handed the same three runs instead of starting three
more, so restarting the worker mid-fan-out would not double-count anything.
Verified against `hatchet-lite` v0.107.0)

```sh
cargo run -p hatchet-client --example batch
```
Expected final line: `batch of 5 run(s) completed with lengths: [7, 5, 4, 6, 6]`
(the task declares `BatchConfig::max_size(5)`; the example triggers five runs
together with one `run_many` call so the engine buffers them into a single
`START_BATCH`, and the handler prints that it was called once with all five
items before answering each one with its own output. Needs an engine that
batches — v0.98.0 and newer; verified against `hatchet-lite` v0.107.0)

```sh
cargo run -p hatchet-client --example otel --features otel
```
Expected final line: `worker returned: hello, HATCHET`
(needs the `otel` feature, which is why this is the one example with
`--features otel` on the command line; it sets up an in-memory OpenTelemetry
exporter and a `tracing-opentelemetry` layer, triggers `greet` inside its own
`caller` span, and `greet`'s handler spawns a child run — `shout` — from
inside the run's own span. It prints the trace id the caller's span carries
and the trace id the worker's handler continued from the `traceparent` the
trigger wrote into the run's metadata — the same id, both times, verified
against `hatchet-lite` v0.107.0 — then the count of spans exported and how
many distinct trace ids they carry: one, for all five)

```sh
HATCHET_CLIENT_TOKEN="$HATCHET_CLIENT_TOKEN" HATCHET_CLIENT_SERVER_URL="http://localhost:8888" \
    cargo run -p hatchet-rest --example rest_admin
```
Expected final line: `rest_admin done`
(unlike the other examples, `rest_admin` is `hatchet-rest`'s, not
`hatchet-client`'s: it does not register a worker or trigger a run, so run it
after one of the others above — it reports the tenant, the workflows and
workers already registered, the runs from the last hour, and creates, lists
and deletes a cron on the first registered workflow. It reaches the engine
over REST, hence `HATCHET_CLIENT_SERVER_URL` instead of
`HATCHET_CLIENT_HOST_PORT`, and needs `-p 8888:8888` from step 1. Verified
against `hatchet-lite` v0.107.0)

## 5. Clean up

```sh
docker rm -f hatchet-rs-examples-engine hatchet-rs-examples-pg
docker network rm hatchet-rs-examples-net
```

Confirm nothing is left behind:

```sh
docker ps -a --filter name=hatchet-rs-examples
docker network ls --filter name=hatchet-rs-examples
```

Both commands should print no rows beyond their header.
