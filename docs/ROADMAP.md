# Roadmap

From a traditional MVP (Redis + manager) to pure p2p, in small steps. Design
background lives in [ARCHITECTURE.md](ARCHITECTURE.md).

Every milestone ends in something that runs. Two habits keep the steps small:

- **Shadow first, then switch.** Run the new mechanism next to the old one,
  compare, and only then make the new one the source of truth.
- **Move one responsibility at a time:** config, then machine list, then status,
  then routing, then job handout.

Nothing in stages B to D should force a rewrite of stage A, as long as the
[seam rule](ARCHITECTURE.md#the-seam-rule) holds.

## Stage A: MVP (Redis + manager)

| #   | Milestone | Done when |
|-----|-----------|-----------|
| A1  | `proto`: Job, slip, status, `Needs` / `Tags` sets, `needs ⊆ tags`, needs → queue name | serde, matching and queue-name tests pass; JSON format pinned by a test |
| A2  | Runner: one queue (`q:any`), one step, inline payload (no iroh) | a pushed job runs and finishes |
| A3  | Multi-step slip, still `q:any` | `upper → reverse` works |
| A4  | Tag detection: auto (arch, os) + configured (gpu, tools) | `kurir tags` prints the right set on x86 and ARM |
| A5  | Worker subscribes to every queue its tags cover | a worker with `{arch:arm64}` serves `q:any` and `q:arch:arm64`, not `q:gpu:cuda` |
| A6  | Cross-queue hop by needs | a slip `any → arch:arm64 → any` runs, two workers on one machine with fake tags |
| A7  | `status:<root>` writes + `kurir status` CLI | you can see which step a run is on |
| A8  | Producer: watch folder → enqueue; worker fetches bytes over iroh-blobs | a dropped file's bytes reach the worker |
| A9  | Release + `done/` / `failed/` | the file moves after the last step |
| A10 | Failures: fatal / retry / dead; producer re-queues dead runs; "no worker can serve this" detection | a killed worker and a bad file each end up correctly; a step whose needs nobody has shows as stuck |
| A11 | Dedupe: deterministic next-task ids + side-effect markers | a crash between "push next" and "ack" produces no double output |
| A12 | Manager: signed config fetch, including each machine's configured tags | a fresh machine needs only manager URL + key |
| A13 | Manager dashboard, showing which tags each worker has | status, and why a step is stuck, visible in a browser |

**MVP = A13.** Roughly scanmanager, made generic.

## Stage B: loosen the manager (it becomes optional)

| #  | Milestone | Done when |
|----|-----------|-----------|
| B1 | Config cached locally; manager not needed after first start | nodes restart with the manager off |
| B2 | Release protocol → irpc | old ALPN deleted, release still works |
| B3 | Manager also writes the machine list + tags into an iroh-docs notebook (shadow) | every node's copy matches the manager's registry |
| B4 | Nodes check peers against the notebook, not the manager | revoke in manager → notebook → peer refused |
| B5 | Non-secret config + tags move to the notebook; secrets go to local files | nodes boot with the manager off |
| B6 | Write key lives on the admin machine; manager stops writing | the manager has no write role left |
| B7 | Manager = dashboard only (or a CLI) | deleting the manager breaks only the UI |

## Stage C: producer owns its jobs (Redis still the transport)

| #  | Milestone | Done when |
|----|-----------|-----------|
| C1 | Workers also report done/failed to the producer over irpc (shadow) | producer's job list matches `status:<root>` |
| C2 | Producer's list becomes the status source of truth; drop `status:<root>` | CLI/dashboard asks producers instead |
| C3 | Producer routes: worker only reports "done", producer picks the next step's queue from its needs and pushes | workers only see `slip[0]` |
| C4 | Producer handles retries, leases and dead runs itself | killing a worker mid-step is recovered by the producer, not apalis |

After C4, Redis is a dumb pipe. Every decision is made by the producer.

## Stage D: p2p backend, matching moves to the producer

| #  | Milestone | Done when |
|----|-----------|-----------|
| D1 | Prototype p2p backend with apalis `BackendBuilder`: fetcher = "give me a job, here are my tags" over irpc | one producer, one worker, in a test |
| D2 | Ack layer: apalis done/fail → irpc report to the producer | outcomes reach the producer without Redis |
| D3 | Producer does the `needs ⊆ tags` match; no derived queue names | an ARM worker only ever gets ARM-capable steps |
| D4 | Hybrid: some needs sets on p2p, others on Redis | echo runs across both |
| D5 | Several producers, found through the notebook | two producers' files both get processed |
| D6 | Gossip "I have work needing {…}" | idle workers stop polling idle producers |
| D7 | Everything on p2p | echo runs with Redis stopped |
| D8 | Decide: delete Redis support, or keep it as an optional backend | — |

**Pure p2p = D7.**

## Risks

- **A10:** with tags, a step can need something no online worker has, and it
  sits in its queue forever. Make "nobody can serve this" visible early; A13's
  dashboard is where you'll see it.
- **C3:** routing moves from workers to the producer. Biggest behavioural change
  before Redis goes away.
- **D1:** unknown whether `BackendBuilder` plus a custom ack layer is enough, or
  the full `Backend` trait is needed.

If any of these fails, every milestone before it still works.
