# Architecture

kurir is a framework for processing files where the data lives on one machine
and the work happens on another. Maybe one box has the better CPU, another the
GPU, another is ARM. Where data lives and where work is done shouldn't be
coupled.

It generalises the scanmanager design (client → Redis → worker, config from a
manager) into libraries an app wires its own steps into.

Status: design only. Nothing here is built or tested yet. See
[ROADMAP.md](ROADMAP.md) for the build order.

## Patterns

Names from *Enterprise Integration Patterns* (Hohpe & Woolf, 2003):

| Pattern | In kurir |
|---|---|
| **Claim Check** | A small ticket goes on the queue; the bytes stay on the producer until a worker claims them |
| **Routing Slip** | Each ticket carries its remaining steps; a worker pops one, runs it, pushes the ticket to the next step's queue |
| **Competing Consumers** | Several workers pull from one queue |
| **Content-Based Router** | A step's capability needs decide its queue |
| **Idempotent Receiver** | Side-effect markers so a re-delivered step doesn't act twice |
| **Dead Letter Channel** | apalis's dead set; the producer re-queues dead runs later |

## Pieces

```mermaid
flowchart LR
    M["Manager: config + node registry + dashboard"]
    P["Producer: has the files"]
    Q["Redis: one queue per needs set"]
    W1["Worker: tags arch:x86_64"]
    W2["Worker: tags gpu:cuda"]
    S["Shared storage"]

    M -. "config, at startup" .-> P
    M -. "config, at startup" .-> W1
    M -. "config, at startup" .-> W2
    P -- "ticket" --> Q
    Q --> W1
    Q --> W2
    W1 <-- "intermediate files" --> S
    W2 <-- "intermediate files" --> S
    W1 -- "pull file / release, iroh" --> P
```

- **Producer**: watches a folder, keeps the bytes (iroh-blobs), enqueues
  tickets, polls status, serves release, moves files to `done/` or `failed/`.
- **Queues** (Redis + apalis-redis): one per distinct needs set.
- **Workers**: listen to every queue their tags cover.
- **Shared storage**: intermediate results between steps, since the next step
  may run elsewhere.
- **Manager**: control plane only (see below).

## One file's journey

```mermaid
sequenceDiagram
    participant P as Producer
    participant Q as Redis
    participant C as Worker (any)
    participant G as Worker (gpu:cuda)
    participant S as Storage

    P->>Q: ticket, slip = [fetch, ocr, release]
    Q->>C: fetch
    C->>P: pull file by hash, iroh
    C->>S: save file
    C->>Q: ticket, slip = [ocr, release]
    Q->>G: ocr
    G->>S: read file, write result
    G->>Q: ticket, slip = [release]
    Q->>C: release
    C->>P: release, iroh
    P->>P: move file to done/
```

The slip gets shorter after each step. That is the whole routing mechanism.

## The ticket

```rust
struct Job<P> {
    root: Ulid,        // one id for the whole run, never changes
    slip: Vec<Step>,   // steps still to do; slip[0] is the current one
    payload: P,        // app data: file hash, storage key, name...
}

struct Step { name: String, needs: BTreeSet<String> }
```

## Capabilities: tags, not fixed queues

Capabilities aren't just "cpu" or "gpu". A step might need ARM, CUDA, ffmpeg,
or something else.

- A worker **has** tags: `arch:arm64`, `gpu:cuda`, `tool:ffmpeg`, `os:linux`…
  Auto-detected (`std::env::consts::ARCH`, OS) plus configured (GPU, tools).
- A step **needs** tags: `ocr` needs `{gpu:cuda}`, `transcode` needs
  `{arch:arm64, tool:ffmpeg}`.
- A worker can run a step when `needs ⊆ tags`.
- Tags are plain strings. Numeric needs become tags at detection time
  (`mem:16g+`).

**On Redis**, queues can't match sets, so each needs set becomes a queue name:
sorted and joined, `{tool:ffmpeg, arch:arm64}` → `q:arch:arm64+tool:ffmpeg`,
empty → `q:any`. A worker subscribes to every queue whose needs it covers,
working them out from the known slip templates. Queue count = number of
distinct needs sets actually used, not number of tags.

**On p2p** (roadmap stage D), the worker sends its tags with "give me a job" and
the producer does the `⊆` check. No derived queue names.

Don't let a ticket name a specific machine. Name a capability, or work is
coupled to location again one layer up.

## Worker loop

```mermaid
flowchart TD
    A["Take a ticket from a queue"] --> B["Run slip[0]"]
    B --> C["Write status:root = step done"]
    C --> D{"More steps?"}
    D -- "yes" --> E["Push ticket with slip[1..] to the queue for slip[1].needs"]
    D -- "no" --> F["Write status:root = finished"]
```

Plain apalis workers, one handler. No apalis-workflow: it chains steps only
within one queue (`ctx.backend.send`, checked in 1.3.0) and its internals
(`push_start` encoding, `Next` result shape) would leak into our code.

## The contract

The framework's real value is the contract its pieces enforce together:

> Fetch happens at least once. A marker makes the effect happen exactly once.
> Release only after the result is durable. Fatal means don't retry; dead means
> retry later.

Failure cases:

1. **Retryable** (peer offline, network): apalis retries the same ticket in the
   same queue. Slip unchanged.
2. **Fatal** (corrupt input): step marks the run fatal in `status:<root>`;
   producer moves the file to `failed/`.
3. **Dead** (out of retries): producer waits and enqueues a new ticket later.
4. **Duplicate** (crash after pushing next, before ack): next ticket's id is
   derived from `root + step index`, and side-effecting steps check a marker.
   Not yet checked: how apalis-redis treats a duplicate task id.
5. **Unservable** (no online worker has the needs): must show as stuck, not
   wait silently.

## Status

One Redis hash per run at `status:<root>`: current step, state, error. The
producer reads it to wait/retry/give up; the dashboard reads it to show
progress. Nobody follows apalis's internal task chain.

## The manager

The control plane. Never in the data path, never a scheduler.

- **Bootstrap config.** A node starts with only the manager URL and its key.
  It fetches Redis/storage credentials, its configured tags and app settings.
  Scopes layer `global < role < machine`.
- **Identity.** Node registry (public key → name, role, tags), ed25519-signed
  requests, revocation by removal.
- **Observability.** Dashboard reading `status:<root>`, queue lengths, dead
  runs, worker tags. Read-only Redis account.
- Later, optional: slip templates (job kind → steps), admin actions (retry,
  cancel) with a separate write account, enrolment links.

Design rule: **if the manager dies, nothing in flight should notice.** Nodes
cache config.

Planned: Rust + Axum on Cloudflare Workers (workers-rs `http` feature), sharing
`proto` with the nodes so the signing string and config types are defined once.
The `redis` crate won't run in a Worker, so RESP goes over `worker::Socket`.
Unverified: bundle size and cold starts.

## The seam rule

**Steps never touch Redis.** Step code only sees `(payload) -> result`. All
infrastructure goes through four seams, so the backend can change underneath:

| Seam | Stage A (Redis) | Stage D (p2p) |
|---|---|---|
| Take a job | apalis `Backend` = `RedisStorage` | own `Backend`: ask a producer over irpc |
| Send to next step | push onto the next queue | tell the producer "done, next is X" |
| Write status | `status:<root>` in Redis | producer's own job list |
| Config + machine list | manager | iroh-docs notebook |

## Going p2p, and what can't be

- **Config + machine list** → one iroh-docs document, a copy on every node,
  written by whoever holds the write key. Secrets stay in local files (the
  document is copied everywhere). Revocation is weak: a removed node keeps its
  copy, so real revocation means a new document.
- **Node ↔ node calls** (fetch, release, report) → irpc.
- **The queue** can't be a CRDT: "exactly one worker takes this job" needs one
  decider. In the p2p design **each producer is the queue for its own files**.
  It must be online anyway, since the bytes live there.
- No special node: the admin is "whoever holds the pen", and any online member
  can seed a new one.

### apalis backend notes (checked against apalis-core 1.3.0)

- `Backend`: `poll_ready`, `poll_next` (lazy: register the waker, don't
  busy-poll), `poll_close`.
- `BackendConfig`: config, id type, and `middleware()`. Acks live here, so a
  p2p backend returns a layer that reports done/failed to the producer.
- `WireFormatBackend`: codec.
- `BackendExt`: blanket impl for every `Backend`; nothing to implement.
- Optional: `FetchById`, `Update`, `Reschedule`, `Vacuum`, `ResumeById`.
- `backend::custom::BackendBuilder` builds a backend from a fetcher stream and
  a sink closure. Good first prototype.
- apalis-redis's default queue name is `type_name::<T>()`. Always set it
  explicitly, or a module rename silently splits the queue.

## Crate layout (planned)

```
proto/      pure types, no I/O, compiles to wasm: Job/Step/slip, tags, status, signing string, config
core/       identity (iroh key), manager client, queues, iroh endpoint
producer/   library: watch → store → ticket → poll status → release
runner/     library: pop slip → run step → push to next queue
manager/    Rust + Axum on Workers, depends on proto
examples/
  echo/     tiny app: fetch → upper (on a tagged queue) → release
```

Libraries never know about any app. An app is a small `main` wiring `producer`
or `runner` to its own filter and steps.

## Prior art

- **Celery** canvas chains, routed per task to queues (`-Q gpu`). Closest
  widely used match.
- **MassTransit Courier**: a literal routing slip, with compensation.
- **Apache Camel**: EIP almost pattern for pattern.
- **Temporal / Hatchet / Inngest**: durable workflows; GPU steps on their own
  task queue. Heavier: you run their server.
- **Ray**: resource-tagged tasks, data stays on the node that made it.
- **Nextflow**: steps declare resources, data staged in and out.

What's unusual here: bytes are pulled peer-to-peer from the producer's own
device, and the producer keeps ownership until release. Most systems assume
shared storage inside one cluster.
