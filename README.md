# kurir-ai: AI-written reference

> **This branch is an AI-written spinoff of kurir.** It exists to be read and
> compared against. The real, hand-written kurir lives on `master`. This branch
> is never merged there, and nothing here is published to crates.io.

It implements stage A of [docs/ROADMAP.md](docs/ROADMAP.md). The design is in
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). There is one commit per milestone,
so `git log` works as an index: compare one milestone without reading ahead.

## Use it as a git dependency

```toml
kurir-ai-proto = { git = "https://github.com/RoganMatrivski/kurir", tag = "ai-v0.1.0" }
```

## Run the checks

Tests need a Redis they can write to. They never use the default port on their own.

```sh
docker run -d --rm --name kurir-ai-test-redis -p 127.0.0.1:56379:6379 redis:8-alpine
KURIR_AI_TEST_REDIS=redis://127.0.0.1:56379 cargo test --workspace
```
