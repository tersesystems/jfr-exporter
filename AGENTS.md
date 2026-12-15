# AGENTS.md

Guidance for agents working in this repository.

## Project Purpose

`jfr-exporter` is a Rust sidecar for on-demand JFR diagnostics. An operator toggles recording on for a service; the sidecar uploads raw JFR chunk files from the JVM's JFR directory to S3 — a lookback backfill of existing chunks when the toggle flips on, then tail-uploads of newly closed chunks — zstd-compressed, with per-chunk marker files tracking state. A downstream writer polls S3, parses the chunks, and inserts events into ClickHouse.

## Repository Layout

Standalone single-crate Cargo project (no workspace):

- `src/main.rs` — `Args` (clap), `Config::from_env()`, S3 client builder (`force_path_style(true)` for custom endpoints such as AWS Emulator), main loop via `tokio::select!` (toggle poll interval, scan interval, SIGINT/SIGTERM drain), inline tests
- `src/chunk.rs` — JFR header constants and helpers: `stem_of()`, `start_time_ns()`, `is_closed()`, `has_marker()`
- `src/uploader.rs` — `Uploader` struct + `S3Putter` trait (mock injection in tests): `build_key()`, `redact()` (shell-out), `upload()` (zstd compress, S3 `PutObject` with exponential-backoff retry), marker file writes
- `src/scanner.rs` — `Scanner`: `backfill()`, `tick()`, `sweep_markers()` (orphan and stale `.failed` markers)
- `src/toggle.rs` — `Toggle` with `AtomicBool`, fires `on_enable` callback on OFF→ON; `TogglePoller`: `poll()`, `read_toggle()`
- `src/emulator_tests.rs` — `#[ignore]`-gated S3 integration tests against AWS Emulator (`cargo test --locked -- --ignored`)
- `dev/aws-emulator.Dockerfile` + `dev/run-aws-emulator.sh` — local AWS Emulator image and lifecycle (`up`/`down`/`env`); writes `dev/aws-emulator.env` (gitignored)
- `testdata/golden.jfr` — real JVM-written recording (OpenJDK 25) pinned by the chunk-header conformance test
- `build-linux.sh` — cross-compile for `aarch64-unknown-linux-musl` via cargo-zigbuild
- `build-docker.sh` — cross-compile, stage binary, `docker build`
- `Dockerfile` — `alpine:3.20` runtime, staged binary + optional `jfr-redact` binary

## Commands

```bash
cargo build --release --locked   # native build
cargo test --locked              # unit tests (inline #[cfg(test)] modules)
cargo test --locked -- --ignored # emulator-gated S3 integration tests (needs dev/run-aws-emulator.sh up + source dev/aws-emulator.env)
dev/run-aws-emulator.sh up       # local AWS Emulator; writes dev/aws-emulator.env
cargo clippy --locked -- -D warnings   # CI gate: pedantic, warnings are errors
./build-linux.sh                 # cross-compile (macOS: needs zig + cargo-zigbuild; Linux: musl-tools)
./build-docker.sh                # cross-compile + stage + docker build -t jfr-exporter
```

Dependencies are exactly pinned (`=` versions) — update deliberately, keep `Cargo.lock` committed.

## Behavior Contracts

- **Chunk detection:** `is_closed()` checks state byte (offset 64) == 0x00 AND declared chunk size (offset 8) == actual file size. `start_time_ns()` reads big-endian i64 at offset 32.
- **Markers:** uploader writes `.uploaded` or `.failed` siblings; scanner sweeps orphan markers and `.failed` markers older than 10 minutes.
- **Toggle:** `read_toggle()` returns `None` for absent/malformed/missing-fields/out-of-range values — treated as off. Out-of-range means negative or above the overflow-safe bounds (`MAX_LOOKBACK_SECONDS`, `MAX_DURATION_SECONDS`) protecting the backfill/duration arithmetic. OFF→ON fires backfill with `lookback_seconds`.
- **Backfill:** uploads closed chunks within `[now - lookback_seconds, now]`, sorted ascending, bounded by a tokio `Semaphore` pool.
- **Chunk-state cache:** `known_marked` `HashSet` capped at 10,000 entries, pruned each tick.
- **Shutdown:** SIGINT/SIGTERM drains (keeps scanning) for `JFR_EXPORTER_SHUTDOWN_DRAIN_MS` before exiting.
- **Env prefix:** configuration env vars use the `JFR_EXPORTER_*` prefix (see README table). Do not rename without coordinating deployments.

## Conventions

- `unsafe_code = "forbid"`; clippy pedantic with warnings denied in CI.
- Log via `tracing`; the default filter target is `jfr_exporter`.
