# kurir-ai2: AI-written reference

> **This branch is an AI-written spinoff of kurir.** It exists to be read and
> compared against. The real, hand-written kurir lives on `master`. This branch
> is never merged there, and nothing here is published to crates.io.
>
> It continues from `kurir-ai` (branch `dev/ai-written`, tag `ai-v0.1.0`) under a
> new name, because the two can't work together.

It implements stage A of [docs/ROADMAP.md](docs/ROADMAP.md) (A1 to A13). The
design is in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). Commits follow the
milestones, so `git log --reverse` works as an index: compare one milestone
without reading ahead.

| Folder | What it is |
|---|---|
| `proto/` | Jobs, tags, status, config, request signing. No I/O, also builds to wasm |
| `core/` | Everything that touches Redis, iroh, the notebook or the manager |
| `runner/` | The worker loop |
| `producer/` | Watches a folder, serves its files, moves them when their run ends |
| `cli/` | `kurir-ai2 id`, `tags`, `status` and `notebook` |
| `manager/` | Registry and dashboard for Cloudflare Workers |
| `examples/echo/` | The smallest complete app |

## Use it as a git dependency

```toml
kurir-ai2-runner = { git = "https://github.com/RoganMatrivski/kurir", tag = "ai-v0.2.0" }
```

## Try it

1. Copy `kurir-ai2.example.toml` to `kurir-ai2.toml` and set `redis_url`.
2. Give the worker its own key: `KURIR_AI2_KEY=worker.key cargo run -p kurir-ai2-cli -- id`.
   Put its id under `peers` in the producer's config, and the producer's id in
   the worker's.
3. Start `cargo run -p kurir-ai2-echo -- producer`.
4. In another terminal, start the worker with a config that has another
   `listen` port: `KURIR_AI2_CONFIG=worker.toml KURIR_AI2_KEY=worker.key KURIR_AI2_DATA=worker-data cargo run -p kurir-ai2-echo -- worker`
5. Drop a text file in `kurir-files/in/`, and watch
   `cargo run -p kurir-ai2-cli -- status`.

## With a notebook

Instead of a full config file on every node, one machine, the admin, keeps the
list of nodes and their settings. It publishes them in a notebook: an iroh-docs
document that every node keeps a copy of. Every node can read all of it, so
passwords stay in each node's own file.

1. Give the manager the registry: copy `manager/.dev.vars.example` to
   `manager/.dev.vars`, fill it in, then `npm install` and `npm run dev` in
   `manager/`. It needs `worker-build` 0.8 (`cargo install worker-build@0.8.7`).
   The admin machine needs the role `admin`.
2. On the admin machine, set a fixed `listen` port in `kurir-ai2.toml`, and run
   `KURIR_AI2_MANAGER=<url> kurir-ai2 notebook`. It prints a ticket.
3. A node's own file then only needs `redis_url`, `listen` and
   `notebook = "<ticket>"`. The rest comes from the registry: `global` settings,
   then the node's role, then the node itself.

After the first start a node has its own copy, and starts without the admin or
the manager. The notebook also says who may connect. Remove a node from the
registry, and within seconds the others hang up on it and refuse it, without a
restart.

### The dashboard

Give the dashboard a Redis login that can only read what it shows:

```
ACL SETUSER viewer on >PASSWORD ~kurir-ai2:status:* ~kurir-ai2:runs ~kurir-ai2:workers +get +zrevrange +zrangebyscore
```

**The dashboard has no login.** Before deploying it, put `/` behind Cloudflare
Access. Leave `/registry` out of that: the admin machine proves itself with its
key.

## Things the docs left open, or that surprised us

- **apalis-redis ignores a task id it already has.** That's what makes queuing
  the next step safe to repeat (`Store::enqueue`).
- **An idle apalis-redis worker looks for jobs only on its heartbeat.** With a
  30 s heartbeat, a job can wait 30 s for a free worker. Ours is 1 s, and how
  long until a worker counts as dead is set separately (`Store::lane`).
- **apalis doesn't count tries that kill the worker,** so a job that crashes its
  worker would come back forever. The runner counts tries itself.
- **apalis keeps finished jobs forever.** Workers clear old ones hourly.
- **`+` can't be in a tag,** since it joins tags in a lane's name. `mem:16g+` in
  the docs would have to be something like `mem:16g-up`.
- **The manager is 334 KiB gzipped.** The bundle size is no problem.

## Known limits

- A step whose worker dies after its effect, but before it returns, runs again.
  Steps must be safe to repeat.
- A node reads its config once, at start. Only the list of nodes is live.
- A removed node still knows the Redis password, and keeps taking jobs it can no
  longer get the files for. Stop it, or change the password.
- `storage` is a folder all workers share, like a network drive. There's no S3.
- A file still being copied into `in/` is taken once it stops changing for a
  second. For slow copies, write elsewhere and rename it in.

## Run the checks

Tests need a Redis they can write to, and never pick one on their own.

```sh
docker run -d --rm --name kurir-ai2-test-redis -p 127.0.0.1:56379:6379 redis:8-alpine
KURIR_AI2_TEST_REDIS=redis://127.0.0.1:56379 cargo test --workspace
```
