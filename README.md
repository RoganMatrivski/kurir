# kurir-ai2: AI-written reference

> **This branch is an AI-written spinoff of kurir.** It exists to be read and
> compared against. The real, hand-written kurir lives on `master`. This branch
> is never merged there, and nothing here is published to crates.io.
>
> **It's temporary.** Every version is a prerelease, and the real kurir will
> replace it.
>
> It continues from `kurir-ai` (branch `dev/ai-written`, tag `ai-v0.1.0`) under a
> new name, because the two can't work together.

It implements stages A and B of [docs/ROADMAP.md](docs/ROADMAP.md) (A1 to A13,
B1 to B7). The design is in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). Commits
follow the milestones, so `git log --reverse` works as an index: compare one
milestone without reading ahead.

| Folder | What it is |
|---|---|
| `proto/` | Jobs, tags, status, config, registry. No I/O, also builds to wasm |
| `core/` | Everything that touches Redis, iroh or the notebook |
| `runner/` | The worker loop |
| `producer/` | Watches a folder, serves its files, moves them when their run ends |
| `cli/` | `kurir-ai2 id`, `tags`, `status` and `notebook` |
| `ffi/` | Lets Python run the steps, through [BoltFFI](https://www.boltffi.dev) |
| `manager/` | Dashboard on Cloudflare Workers. Optional, nothing depends on it |
| `examples/echo/` | The smallest complete app |

## Use it as a git dependency

```toml
kurir-ai2-runner = { git = "https://github.com/RoganMatrivski/kurir", tag = "ai-v0.2.0-alpha.1" }
```

## Use it from Python

Python can run the steps of a worker. There's a wheel for Python 3.12 and 3.14, on
Windows x64, Linux x64 and Linux ARM64. It has everything inside, so no Rust is
needed. Pick the file for your machine from the
[release](https://github.com/RoganMatrivski/kurir/releases), and install it by its
link. It isn't published on PyPI, so `pip install kurir-ai2` could get you someone
else's package.

```sh
pip install https://github.com/RoganMatrivski/kurir/releases/download/ai-v0.2.0-alpha.1/kurir_ai2-0.2.0a1-cp314-cp314-win_amd64.whl
```

```python
import asyncio
from pathlib import Path

import kurir_ai2


class Steps:
    def run(self, step, file):
        folder = Path(file.folder)
        data = (folder / "input").read_bytes()
        if not data:
            return False, kurir_ai2.StepError(message="the file is empty", retry=False)
        (folder / "output").write_bytes(data.upper())
        return True, None


worker = kurir_ai2.Worker(["upper"], Steps())
try:
    asyncio.run(worker.wait())
except KeyboardInterrupt:
    pass
finally:
    worker.stop()
    asyncio.run(worker.wait())
```

It's a node like any other: it reads `kurir-ai2.toml`, has a key, and can use the
notebook. The steps `fetch` and `release` are built in.

- `run` returns `True, None` when the step is done, or `False` and a `StepError`.
  With `retry=True`, or after an exception, the step is tried again, up to 5 times.
- `file` has the run's `id`, its `folder`, and the file's `name`. The name comes
  from another machine, so only show it, and never use it in a path.
- `run` can be called from several threads at once, and must be a plain `def`.
- Always `stop()` and `wait()` before the program ends, so the step in hand can
  finish.

These wheels don't load on Alpine Linux.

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

1. On the admin machine, copy `kurir-ai2.registry.example.toml` to
   `kurir-ai2.registry.toml` and fill it in. The admin machine goes in there too.
2. Set a fixed `listen` port in its `kurir-ai2.toml`, and run
   `kurir-ai2 notebook`. It prints a ticket, and publishes every change you save.
3. A node's own file then only needs `redis_url`, `listen` and
   `notebook = "<ticket>"`. The rest comes from the registry: `global` settings,
   then the node's role, then the node itself.

After the first start a node has its own copy, and starts without the admin. The
notebook also says who may connect. Remove a node from the registry, and within
seconds the others hang up on it and refuse it, without a restart. Other changes
count from a node's next start.

Any running node can bring in a new one. It logs a ticket of its own at start.

The right to write is in the admin machine's data folder, `kurir-ai2-data`, and
nowhere else. **Back it up**, together with `kurir-ai2.key`. Without it you need a
new notebook, and a new ticket on every node.

To shut a node out for good, remove it from the registry and change the Redis
password. It keeps the copy of the notebook it already has.

## The dashboard

`manager/` is a web page that shows workers and runs. To run it on your machine,
copy `manager/.dev.vars.example` to `manager/.dev.vars`, fill it in, then
`npm install` and `npm run dev` in `manager/`. It needs `worker-build` 0.8
(`cargo install worker-build@0.8.7`).

Give the dashboard a Redis login that can only read what it shows:

```
ACL SETUSER viewer on >PASSWORD ~kurir-ai2:status:* ~kurir-ai2:runs ~kurir-ai2:workers +get +zrevrange +zrangebyscore
```

**The dashboard has no login.** Before deploying it, put `/` behind Cloudflare
Access. It needs one secret, `STATUS_REDIS_URL`, with that login. If your nodes
use another `prefix`, change it in `manager/wrangler.toml` too.

## Where stage B differs from the roadmap

- **B3: the admin machine writes the notebook, not the manager.** A Cloudflare
  Worker only runs while it answers a request, so it can't be an iroh node.
- **B3: one entry holds the whole registry,** not one entry per machine. A change
  arrives complete or not at all.
- **B1 is gone again.** The notebook replaced its cache in B5. The commit is still
  there to read.
- **B4 covers every protocol, in both directions** (`core/src/gate.rs`). In stage
  A only producers checked who was calling.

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
- **The dashboard is 270 KiB gzipped.** The bundle size is no problem.
- **The latest iroh-docs (0.101) needs iroh-blobs 0.103,** not the latest one.
- **iroh-docs doesn't try again** when a peer was away, and forgets over a restart
  that an entry still lacks its content. Nodes sync again every 30 s and fetch
  what's missing themselves (`core/src/notebook.rs`).
- **iroh-docs and iroh-blobs save on their own schedules,** up to a second apart. A
  crash in between can keep an entry but lose its content, so nodes remember the
  last complete registry.
- **iroh's `Router` closes the file store when it shuts down.** Closing it again is
  an error.
- **BoltFFI keeps Python's lock (the GIL) during every call into Rust.** A call that
  waits for a Python step would hang forever, so only `async` ones wait
  (`ffi/src/lib.rs`).
- **BoltFFI needs `rlib` in `crate-type`.** With only `cdylib` it finds nothing to
  export.

## Known limits

- A step whose worker dies after its effect, but before it returns, runs again.
  Steps must be safe to repeat.
- A node reads its config once, at start. Only the list of nodes is live.
- A removed node still knows the Redis password, and keeps taking jobs it can no
  longer get the files for. Stop it, or change the password.
- A node whose clock is more than 10 minutes behind the admin's refuses its
  changes. If the admin's clock is set back, it can't publish until the clock is
  past its last change.
- Only one machine can write the notebook.
- Python can only run steps. Sending files in needs a Rust producer.
- `storage` is a folder all workers share, like a network drive. There's no S3.
- A file still being copied into `in/` is taken once it stops changing for a
  second. For slow copies, write elsewhere and rename it in.

## Run the checks

Tests need a Redis they can write to, and never pick one on their own.

```sh
docker run -d --rm --name kurir-ai2-test-redis -p 127.0.0.1:56379:6379 redis:8-alpine
KURIR_AI2_TEST_REDIS=redis://127.0.0.1:56379 cargo test --workspace
```

For the Python side, build a wheel with [BoltFFI](https://www.boltffi.dev) 0.32.1,
install it, and run its test:

```sh
cd ffi && boltffi pack python --release && cd ..
pip install ffi/dist/python/wheelhouse/*.whl
cargo build -p kurir-ai2-echo -p kurir-ai2-cli
KURIR_AI2_TEST_REDIS=redis://127.0.0.1:56379 python ffi/tests/test_worker.py
```
